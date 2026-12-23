using Microsoft.Extensions.Logging;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace I3X4Databricks
{
    /// <summary>A single OPC UA telemetry reading. <see cref="Timestamp"/> is in UTC.</summary>
    public sealed record TelemetryRow(string Subject, string Name, DateTime Timestamp, string Value);

    /// <summary>
    /// Reads the OPC UA metadata and telemetry from the Unity Catalog schema created by SetupDatabricks.sh and
    /// the opcua_setup notebook (<c>opcua_metadata_lkv</c>, <c>opcua_metadata_raw</c>, <c>opcua_telemetry</c>).
    /// </summary>
    public sealed class DatabricksDataService
    {
        // Only telemetry from the last hour counts as a current value. This also bounds the table scan.
        private const string CurrentValueWindow = "INTERVAL 1 HOUR";

        // Resolves the requested variables, passed as a JSON array, to rows that telemetry can be matched against.
        private const string RequestedVariables =
            "(SELECT v.Subject, v.Name FROM "
            + "(SELECT explode(from_json(:variables, 'array<struct<Subject:string,Name:string>>')) AS v))";

        private readonly DatabricksSqlClient _client;
        private readonly ILogger<DatabricksDataService> _logger;
        private readonly string _schema;
        private readonly TimeSpan _metadataCacheTtl;

        // The metadata query backs nearly every request, but OPC UA metadata changes rarely. The semaphore
        // ensures that concurrent requests trigger a single refresh.
        private readonly SemaphoreSlim _hierarchyLock = new(1, 1);
        private Isa95Hierarchy _hierarchy;
        private DateTime _hierarchyUtc = DateTime.MinValue;

        private volatile string _catalog;

        public DatabricksDataService(DatabricksSqlClient client, ILogger<DatabricksDataService> logger)
        {
            _client = client;
            _logger = logger;
            _catalog = Environment.GetEnvironmentVariable("UC_CATALOG");

            string schema = Environment.GetEnvironmentVariable("UC_SCHEMA");
            _schema = string.IsNullOrEmpty(schema) ? "ontologies" : schema;

            _metadataCacheTtl = TimeSpan.FromSeconds(GetNonNegativeInt("I3X_METADATA_CACHE_SECONDS", 60));
            HistoryMaxRows = Math.Max(1, GetNonNegativeInt("I3X_HISTORY_MAX_ROWS", 500_000));
        }

        /// <summary>Maximum number of readings returned by a single history request.</summary>
        public int HistoryMaxRows { get; }

        /// <summary>
        /// Returns the ISA-95 containment tree built from the current metadata, cached for
        /// I3X_METADATA_CACHE_SECONDS (default 60, 0 disables the cache).
        /// </summary>
        public async Task<Isa95Hierarchy> GetHierarchyAsync(CancellationToken cancellationToken)
        {
            await _hierarchyLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                if (_hierarchy == null || DateTime.UtcNow - _hierarchyUtc >= _metadataCacheTtl)
                {
                    _hierarchy = new Isa95Hierarchy(await QueryMetadataAsync(cancellationToken).ConfigureAwait(false));
                    _hierarchyUtc = DateTime.UtcNow;
                }

                return _hierarchy;
            }
            finally
            {
                _hierarchyLock.Release();
            }
        }

        /// <summary>Returns the latest reading of each given variable that reported within the last hour.</summary>
        public async Task<Dictionary<(string Subject, string Name), TelemetryRow>> GetCurrentValuesAsync(
            IEnumerable<Isa95Hierarchy.Node> variables,
            CancellationToken cancellationToken)
        {
            string variablesJson = ToJson(variables);
            if (variablesJson == null)
            {
                return new Dictionary<(string, string), TelemetryRow>();
            }

            string statement =
                "SELECT Subject, Name, unix_micros(MAX(Timestamp)) AS TimestampMicros, "
                + "max_by(Value, Timestamp) AS Value "
                + "FROM " + await TableAsync("opcua_telemetry", cancellationToken).ConfigureAwait(false) + " "
                + "WHERE Timestamp > current_timestamp() - " + CurrentValueWindow + " "
                + "AND (Subject, Name) IN " + RequestedVariables + " "
                + "GROUP BY Subject, Name";

            var rows = await _client.QueryAsync(
                statement,
                new Dictionary<string, string> { ["variables"] = variablesJson },
                cancellationToken).ConfigureAwait(false);

            return rows.Select(ToTelemetryRow).ToDictionary(r => (r.Subject, r.Name));
        }

        /// <summary>
        /// Returns the readings of the given variables between <paramref name="start"/> and
        /// <paramref name="end"/> (inclusive), newest first. When more than <see cref="HistoryMaxRows"/> readings
        /// match, the oldest are dropped and Truncated is true.
        /// </summary>
        public async Task<(List<TelemetryRow> Rows, bool Truncated)> GetHistoryAsync(
            IEnumerable<Isa95Hierarchy.Node> variables,
            DateTimeOffset start,
            DateTimeOffset end,
            CancellationToken cancellationToken)
        {
            string variablesJson = ToJson(variables);
            if (variablesJson == null)
            {
                return (new List<TelemetryRow>(), false);
            }

            string statement =
                "SELECT Subject, Name, unix_micros(Timestamp) AS TimestampMicros, Value "
                + "FROM " + await TableAsync("opcua_telemetry", cancellationToken).ConfigureAwait(false) + " "
                + "WHERE Timestamp BETWEEN CAST(:startTime AS TIMESTAMP) AND CAST(:endTime AS TIMESTAMP) "
                + "AND (Subject, Name) IN " + RequestedVariables + " "
                + "ORDER BY Timestamp DESC "
                + "LIMIT " + (HistoryMaxRows + 1L).ToString(CultureInfo.InvariantCulture);

            var rows = await _client.QueryAsync(
                statement,
                new Dictionary<string, string>
                {
                    ["variables"] = variablesJson,
                    ["startTime"] = ToSqlTimestamp(start),
                    ["endTime"] = ToSqlTimestamp(end)
                },
                cancellationToken).ConfigureAwait(false);

            bool truncated = rows.Count > HistoryMaxRows;
            return (rows.Take(HistoryMaxRows).Select(ToTelemetryRow).ToList(), truncated);
        }

        /// <summary>Formats a UTC timestamp as RFC 3339.</summary>
        public static string ToRfc3339(DateTime utc) =>
            DateTime.SpecifyKind(utc, DateTimeKind.Utc).ToString("yyyy-MM-ddTHH:mm:ss.fffffffK", CultureInfo.InvariantCulture);

        // One row per OPC UA variable (Subject + Name) with its asset's ISA-95 path and OPC UA type information.
        // DISTINCT is required because the view returns several rows for metadata with identical timestamps.
        private async Task<List<Dictionary<string, string>>> QueryMetadataAsync(CancellationToken cancellationToken)
        {
            string statement =
                "SELECT DISTINCT Subject, DataSetName, Name, DisplayName, Type, DataType, BuiltInType, NodeId, "
                + "NamespaceUri, Enterprise, Site, Area, Line, Workcell "
                + "FROM " + await TableAsync("opcua_metadata_lkv", cancellationToken).ConfigureAwait(false) + " "
                + "ORDER BY Enterprise, Site, Area, Line, Workcell, Subject, Name";

            var rows = await _client.QueryAsync(statement, null, cancellationToken).ConfigureAwait(false);
            await ResolveMissingNamespacesAsync(rows, cancellationToken).ConfigureAwait(false);
            return rows;
        }

        /// <summary>
        /// UA Cloud Publisher embeds the namespace URI in DataSetName, surfaced as NamespaceUri. Producers that
        /// omit it (e.g. Azure IoT Operations) still carry the server's namespace table in the raw metadata
        /// message (OPC UA Part 14); its first entry after the base namespace is the application's own.
        /// </summary>
        private async Task ResolveMissingNamespacesAsync(
            List<Dictionary<string, string>> rows,
            CancellationToken cancellationToken)
        {
            var unresolved = rows
                .Where(r => string.IsNullOrEmpty(r["NamespaceUri"]) && !string.IsNullOrEmpty(r["Subject"]))
                .ToList();
            if (unresolved.Count == 0)
            {
                return;
            }

            string statement =
                "SELECT Subject, min_by(NamespaceUri, Idx) AS NamespaceUri FROM ("
                + "SELECT Subject, posexplode(Namespaces) AS (Idx, NamespaceUri) FROM ("
                + "SELECT regexp_extract(get_json_object(payload, '$.DataSetWriterId'), '^([^/]+)', 1) AS Subject, "
                + "from_json(get_json_object(payload, '$.MetaData.Namespaces'), 'array<string>') AS Namespaces "
                + "FROM " + await TableAsync("opcua_metadata_raw", cancellationToken).ConfigureAwait(false) + ")) "
                + "WHERE Idx > 0 AND NamespaceUri <> '' "
                + "AND Subject IN (SELECT explode(from_json(:subjects, 'array<string>'))) "
                + "GROUP BY Subject";

            List<Dictionary<string, string>> namespaces;
            try
            {
                namespaces = await _client.QueryAsync(
                    statement,
                    new Dictionary<string, string>
                    {
                        ["subjects"] = JsonSerializer.Serialize(unresolved.Select(r => r["Subject"]).Distinct())
                    },
                    cancellationToken).ConfigureAwait(false);
            }
            catch (DatabricksException ex) when (ex.IsTableNotFound)
            {
                // Unlike the other tables, opcua_metadata_raw is only created once the ingestion job has started.
                _logger.LogWarning("opcua_metadata_raw does not exist yet; some namespaces cannot be resolved.");
                return;
            }

            var bySubject = namespaces.ToDictionary(r => r["Subject"], r => r["NamespaceUri"]);
            foreach (var row in unresolved)
            {
                if (bySubject.TryGetValue(row["Subject"], out var namespaceUri))
                {
                    row["NamespaceUri"] = namespaceUri;
                }
            }
        }

        // Fully-qualified table name. When UC_CATALOG isn't set, the warehouse's current catalog is used, which
        // is how SetupDatabricks.sh picks the catalog to deploy to.
        private async Task<string> TableAsync(string name, CancellationToken cancellationToken)
        {
            if (string.IsNullOrEmpty(_catalog))
            {
                var rows = await _client.QueryAsync("SELECT current_catalog() AS Catalog", null, cancellationToken)
                    .ConfigureAwait(false);
                string catalog = rows.FirstOrDefault()?["Catalog"];
                if (string.IsNullOrEmpty(catalog) || catalog == "spark_catalog")
                {
                    throw new DatabricksException(
                        "Could not resolve a Unity Catalog catalog from the SQL warehouse. Set UC_CATALOG.");
                }
                _catalog = catalog;
            }

            return $"{QuoteIdentifier(_catalog)}.{QuoteIdentifier(_schema)}.{name}";
        }

        private static string QuoteIdentifier(string identifier) =>
            "`" + identifier.Replace("`", "``", StringComparison.Ordinal) + "`";

        // Returns null when there are no variables to query.
        private static string ToJson(IEnumerable<Isa95Hierarchy.Node> variables)
        {
            var keys = variables.Select(v => (v.Subject, v.VariableName)).Distinct()
                .Select(k => new { k.Subject, Name = k.VariableName }).ToList();
            return keys.Count == 0 ? null : JsonSerializer.Serialize(keys);
        }

        private static string ToSqlTimestamp(DateTimeOffset value) =>
            value.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'", CultureInfo.InvariantCulture);

        // Timestamps are exchanged as epoch microseconds: lossless and independent of the session time zone.
        private static TelemetryRow ToTelemetryRow(Dictionary<string, string> row) =>
            new(row["Subject"],
                row["Name"],
                DateTime.UnixEpoch.AddMicroseconds(long.Parse(row["TimestampMicros"], CultureInfo.InvariantCulture)),
                row["Value"]);

        private static int GetNonNegativeInt(string variable, int defaultValue) =>
            int.TryParse(Environment.GetEnvironmentVariable(variable), out int value) && value >= 0
                ? value
                : defaultValue;
    }
}
