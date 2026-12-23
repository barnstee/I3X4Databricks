using Azure.Core;
using Azure.Identity;
using Microsoft.Extensions.Logging;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace I3X4Databricks
{
    /// <summary>
    /// Runs read-only SQL on a Databricks SQL warehouse through the Statement Execution REST API
    /// (<c>/api/2.0/sql/statements</c>), the same API and warehouse that SetupDatabricks.sh uses to create the
    /// OPC UA tables.
    /// </summary>
    public sealed class DatabricksSqlClient
    {
        // Application id of the Azure Databricks login application (constant for all tenants).
        private const string DatabricksScope = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default";

        // The double slash is intentional: the ARM audience itself ends with a slash.
        private const string ArmScope = "https://management.core.windows.net//.default";

        private const int MaxAttempts = 4;

        // Upper bound for a statement, including the time a stopped warehouse needs to start.
        private static readonly TimeSpan StatementTimeout = TimeSpan.FromMinutes(5);

        private readonly HttpClient _http;
        private readonly ILogger<DatabricksSqlClient> _logger;
        private readonly Uri _workspace;
        private readonly string _personalAccessToken;
        private readonly string _workspaceResourceId;
        private readonly string _warehouseName;
        private readonly TokenCredential _credential;
        private readonly ConcurrentDictionary<string, AccessToken> _tokens = new();
        private volatile string _warehouseId;

        public DatabricksSqlClient(HttpClient http, ILogger<DatabricksSqlClient> logger)
        {
            _http = http;
            _logger = logger;
            _workspace = ParseWorkspaceUrl(Environment.GetEnvironmentVariable("DATABRICKS_WORKSPACE_URL"));
            _personalAccessToken = Environment.GetEnvironmentVariable("DATABRICKS_TOKEN");
            _workspaceResourceId = Environment.GetEnvironmentVariable("WORKSPACE_RESOURCE_ID");
            _warehouseId = Environment.GetEnvironmentVariable("DATABRICKS_WAREHOUSE_ID");

            string warehouseName = Environment.GetEnvironmentVariable("WAREHOUSE_NAME");
            _warehouseName = string.IsNullOrEmpty(warehouseName) ? "ManufacturingOntologies" : warehouseName;

            if (string.IsNullOrEmpty(_personalAccessToken))
            {
                string managedIdentityClientId = Environment.GetEnvironmentVariable("MANAGED_IDENTITY_CLIENT_ID");
                _credential = string.IsNullOrEmpty(managedIdentityClientId)
                    ? new DefaultAzureCredential(new DefaultAzureCredentialOptions
                    {
                        TenantId = Environment.GetEnvironmentVariable("AZURE_TENANT_ID")
                    })
                    : new ManagedIdentityCredential(
                        ManagedIdentityId.FromUserAssignedClientId(managedIdentityClientId));
            }
        }

        /// <summary>
        /// Executes a SQL statement and returns every result row as a column-name → value dictionary. Values are
        /// passed as named parameters (<c>:name</c>), never concatenated into the statement.
        /// </summary>
        public async Task<List<Dictionary<string, string>>> QueryAsync(
            string statement,
            IReadOnlyDictionary<string, string> parameters,
            CancellationToken cancellationToken)
        {
            if (_workspace == null)
            {
                throw new DatabricksException("DATABRICKS_WORKSPACE_URL is not configured.", notConfigured: true);
            }

            try
            {
                return await ExecuteAsync(statement, parameters, "INLINE", cancellationToken).ConfigureAwait(false);
            }
            catch (DatabricksException ex) when (ex.IsInlineLimitExceeded)
            {
                // Inline results are capped at 25 MiB. Larger ones must be downloaded from pre-signed URLs.
                _logger.LogInformation("Result exceeds the inline limit, retrying with external links.");
                return await ExecuteAsync(statement, parameters, "EXTERNAL_LINKS", cancellationToken).ConfigureAwait(false);
            }
        }

        private async Task<List<Dictionary<string, string>>> ExecuteAsync(
            string statement,
            IReadOnlyDictionary<string, string> parameters,
            string disposition,
            CancellationToken cancellationToken)
        {
            var body = new Dictionary<string, object>
            {
                ["warehouse_id"] = await GetWarehouseIdAsync(cancellationToken).ConfigureAwait(false),
                ["statement"] = statement,
                ["parameters"] = (parameters ?? new Dictionary<string, string>())
                    .Select(p => new { name = p.Key, value = p.Value, type = "STRING" }),
                ["format"] = "JSON_ARRAY",
                ["disposition"] = disposition,
                ["wait_timeout"] = "30s",
                ["on_wait_timeout"] = "CONTINUE"
            };

            DateTime deadline = DateTime.UtcNow + StatementTimeout;
            JsonElement response = await SendAsync(HttpMethod.Post, "/api/2.0/sql/statements", body, cancellationToken)
                .ConfigureAwait(false);
            string statementId = GetString(response, "statement_id");

            try
            {
                int pollMs = 250;
                while (GetState(response) is "PENDING" or "RUNNING")
                {
                    if (DateTime.UtcNow > deadline)
                    {
                        throw new DatabricksException($"SQL statement {statementId} timed out.");
                    }

                    await Task.Delay(pollMs, cancellationToken).ConfigureAwait(false);
                    pollMs = Math.Min(pollMs * 2, 2000);
                    response = await SendAsync(
                        HttpMethod.Get, "/api/2.0/sql/statements/" + statementId, null, cancellationToken)
                        .ConfigureAwait(false);
                }
            }
            catch (Exception)
            {
                await TryCancelAsync(statementId).ConfigureAwait(false);
                throw;
            }

            string state = GetState(response);
            if (state != "SUCCEEDED")
            {
                string message = response.TryGetProperty("status", out var status) &&
                                 status.TryGetProperty("error", out var error)
                    ? GetString(error, "message")
                    : null;
                throw new DatabricksException($"SQL statement failed (state={state}): {message}");
            }

            return await ReadRowsAsync(response, cancellationToken).ConfigureAwait(false);
        }

        private async Task<List<Dictionary<string, string>>> ReadRowsAsync(
            JsonElement response,
            CancellationToken cancellationToken)
        {
            var rows = new List<Dictionary<string, string>>();
            if (!response.TryGetProperty("result", out var chunk) || chunk.ValueKind != JsonValueKind.Object)
            {
                return rows;
            }

            string[] columns = response.GetProperty("manifest").GetProperty("schema").GetProperty("columns")
                .EnumerateArray().Select(c => GetString(c, "name")).ToArray();

            while (true)
            {
                string next = GetString(chunk, "next_chunk_internal_link");

                if (chunk.TryGetProperty("data_array", out var data))
                {
                    AddRows(rows, columns, data);
                }

                if (chunk.TryGetProperty("external_links", out var links) && links.ValueKind == JsonValueKind.Array)
                {
                    foreach (JsonElement link in links.EnumerateArray())
                    {
                        AddRows(rows, columns, await DownloadAsync(
                            GetString(link, "external_link"), cancellationToken).ConfigureAwait(false));
                        next = GetString(link, "next_chunk_internal_link");
                    }
                }

                if (string.IsNullOrEmpty(next))
                {
                    return rows;
                }

                chunk = await SendAsync(HttpMethod.Get, next, null, cancellationToken).ConfigureAwait(false);
            }
        }

        private static void AddRows(List<Dictionary<string, string>> rows, string[] columns, JsonElement data)
        {
            if (data.ValueKind != JsonValueKind.Array)
            {
                return;
            }

            foreach (JsonElement values in data.EnumerateArray())
            {
                var row = new Dictionary<string, string>(columns.Length);
                for (int i = 0; i < columns.Length; i++)
                {
                    JsonElement value = values[i];
                    row[columns[i]] = value.ValueKind == JsonValueKind.Null ? null : value.ToString();
                }
                rows.Add(row);
            }
        }

        private async Task<string> GetWarehouseIdAsync(CancellationToken cancellationToken)
        {
            if (!string.IsNullOrEmpty(_warehouseId))
            {
                return _warehouseId;
            }

            JsonElement response = await SendAsync(HttpMethod.Get, "/api/2.0/sql/warehouses", null, cancellationToken)
                .ConfigureAwait(false);

            if (response.TryGetProperty("warehouses", out var warehouses))
            {
                foreach (JsonElement warehouse in warehouses.EnumerateArray())
                {
                    if (GetString(warehouse, "name") == _warehouseName)
                    {
                        return _warehouseId = GetString(warehouse, "id");
                    }
                }
            }

            throw new DatabricksException(
                $"SQL warehouse '{_warehouseName}' was not found or the caller has no CAN USE permission on it.");
        }

        // Pre-signed URLs carry their own authorization; the Databricks token must not be sent to them.
        private Task<JsonElement> DownloadAsync(string url, CancellationToken cancellationToken) =>
            SendWithRetryAsync(
                () => Task.FromResult(new HttpRequestMessage(HttpMethod.Get, url)), cancellationToken);

        private Task<JsonElement> SendAsync(
            HttpMethod method, string path, object body, CancellationToken cancellationToken)
        {
            var uri = new Uri(_workspace, path);
            if (uri.Authority != _workspace.Authority || uri.Scheme != _workspace.Scheme)
            {
                throw new DatabricksException("Refusing to send credentials outside of the configured workspace.");
            }

            return SendWithRetryAsync(async () =>
            {
                var request = new HttpRequestMessage(method, uri);
                if (body != null)
                {
                    request.Content = JsonContent.Create(body);
                }

                if (!string.IsNullOrEmpty(_personalAccessToken))
                {
                    request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", _personalAccessToken);
                    return request;
                }

                request.Headers.Authorization = new AuthenticationHeaderValue(
                    "Bearer", await GetTokenAsync(DatabricksScope, cancellationToken).ConfigureAwait(false));

                // Lets an identity that has an Azure role on the workspace resource, but isn't a workspace user,
                // sign in. SetupDatabricks.sh authenticates the same way.
                if (!string.IsNullOrEmpty(_workspaceResourceId))
                {
                    request.Headers.Add("X-Databricks-Azure-SP-Management-Token",
                        await GetTokenAsync(ArmScope, cancellationToken).ConfigureAwait(false));
                    request.Headers.Add("X-Databricks-Azure-Workspace-Resource-Id", _workspaceResourceId);
                }

                return request;
            }, cancellationToken);
        }

        // All statements are read-only, so repeating a request after a transient failure is safe.
        private async Task<JsonElement> SendWithRetryAsync(
            Func<Task<HttpRequestMessage>> createRequest, CancellationToken cancellationToken)
        {
            for (int attempt = 1; ; attempt++)
            {
                TimeSpan delay = TimeSpan.FromMilliseconds(500 * Math.Pow(2, attempt - 1) + Random.Shared.Next(0, 250));

                try
                {
                    using HttpRequestMessage request = await createRequest().ConfigureAwait(false);
                    using HttpResponseMessage response =
                        await _http.SendAsync(request, cancellationToken).ConfigureAwait(false);

                    if (response.IsSuccessStatusCode)
                    {
                        return await response.Content.ReadFromJsonAsync<JsonElement>(cancellationToken)
                            .ConfigureAwait(false);
                    }

                    if (!IsTransient(response.StatusCode) || attempt == MaxAttempts)
                    {
                        string error = await response.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
                        throw new DatabricksException(
                            $"{request.Method} {request.RequestUri.AbsolutePath} returned {(int)response.StatusCode}: {error}");
                    }

                    if (response.Headers.RetryAfter?.Delta is { } retryAfter && retryAfter > delay)
                    {
                        delay = retryAfter < TimeSpan.FromSeconds(30) ? retryAfter : TimeSpan.FromSeconds(30);
                    }

                    _logger.LogWarning("Databricks returned {Status}, retry {Attempt} after {Delay}.",
                        (int)response.StatusCode, attempt, delay);
                }
                catch (AuthenticationFailedException ex)
                {
                    throw new DatabricksException("Could not acquire a Microsoft Entra ID token: " + ex.Message, ex);
                }
                catch (Exception ex) when (IsConnectionFailure(ex, cancellationToken))
                {
                    if (attempt == MaxAttempts)
                    {
                        throw new DatabricksException("Databricks could not be reached: " + ex.Message, ex);
                    }

                    _logger.LogWarning("Databricks request failed ({Message}), retry {Attempt} after {Delay}.",
                        ex.Message, attempt, delay);
                }
                catch (JsonException ex)
                {
                    throw new DatabricksException("Databricks returned an unexpected response.", ex);
                }

                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
        }

        private static bool IsTransient(HttpStatusCode status) =>
            status is HttpStatusCode.RequestTimeout or HttpStatusCode.TooManyRequests || (int)status >= 500;

        // An OperationCanceledException without a cancelled caller is an HttpClient timeout.
        private static bool IsConnectionFailure(Exception ex, CancellationToken cancellationToken) =>
            ex is HttpRequestException ||
            (ex is OperationCanceledException && !cancellationToken.IsCancellationRequested);

        private async Task TryCancelAsync(string statementId)
        {
            try
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                await SendAsync(HttpMethod.Post, $"/api/2.0/sql/statements/{statementId}/cancel",
                    new Dictionary<string, object>(), timeout.Token).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Could not cancel statement {StatementId}.", statementId);
            }
        }

        private async Task<string> GetTokenAsync(string scope, CancellationToken cancellationToken)
        {
            // Not every credential caches its tokens (e.g. the Azure CLI starts a process per call).
            if (_tokens.TryGetValue(scope, out var cached) &&
                cached.ExpiresOn > DateTimeOffset.UtcNow.AddMinutes(5))
            {
                return cached.Token;
            }

            AccessToken token = await _credential
                .GetTokenAsync(new TokenRequestContext(new[] { scope }), cancellationToken).ConfigureAwait(false);
            _tokens[scope] = token;
            return token.Token;
        }

        private static Uri ParseWorkspaceUrl(string value)
        {
            if (string.IsNullOrWhiteSpace(value))
            {
                return null;
            }

            string url = value.Contains("://", StringComparison.Ordinal) ? value.Trim() : "https://" + value.Trim();
            if (!Uri.TryCreate(url, UriKind.Absolute, out var uri) ||
                (uri.Scheme != Uri.UriSchemeHttps && !(uri.Scheme == Uri.UriSchemeHttp && uri.IsLoopback)))
            {
                throw new InvalidOperationException(
                    "DATABRICKS_WORKSPACE_URL must be a workspace host name or an https URL, "
                    + "e.g. adb-123.4.azuredatabricks.net.");
            }

            return uri;
        }

        private static string GetState(JsonElement response) =>
            response.TryGetProperty("status", out var status) ? GetString(status, "state") : null;

        private static string GetString(JsonElement element, string property) =>
            element.TryGetProperty(property, out var value) && value.ValueKind == JsonValueKind.String
                ? value.GetString()
                : null;
    }

    /// <summary>Raised when Databricks is not configured, not reachable or rejects a statement.</summary>
    public sealed class DatabricksException : Exception
    {
        public DatabricksException(string message, bool notConfigured = false) : base(message)
        {
            NotConfigured = notConfigured;
        }

        public DatabricksException(string message, Exception inner) : base(message, inner)
        {
        }

        public bool NotConfigured { get; }

        public bool IsTableNotFound => Message.Contains("TABLE_OR_VIEW_NOT_FOUND", StringComparison.Ordinal);

        public bool IsInlineLimitExceeded =>
            Message.Contains("EXTERNAL_LINKS", StringComparison.OrdinalIgnoreCase) ||
            Message.Contains("Inline byte limit exceeded", StringComparison.OrdinalIgnoreCase);
    }
}
