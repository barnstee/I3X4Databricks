using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace I3X4Databricks.Controllers
{
    /// <summary>
    /// Implements the i3X 1.0 subscriptions family: create, register, unregister, list, delete, sync and
    /// stream (SSE).
    ///
    /// A SQL warehouse can't push changes, so both sync and stream poll <c>opcua_telemetry</c> for values newer
    /// than each monitored element's high-water mark.
    /// </summary>
    [ApiController]
    [Route("v1/subscriptions")]
    public sealed class SubscriptionsController : ControllerBase
    {
        private readonly DatabricksDataService _databricks;
        private readonly SubscriptionStore _store;
        private readonly ILogger<SubscriptionsController> _logger;

        public SubscriptionsController(
            DatabricksDataService databricks,
            SubscriptionStore store,
            ILogger<SubscriptionsController> logger)
        {
            _databricks = databricks;
            _store = store;
            _logger = logger;
        }

        [HttpPost]
        public ActionResult<SuccessResponse<CreateSubscriptionResponse>> Create(
            [FromBody] CreateSubscriptionRequest request)
        {
            if (string.IsNullOrEmpty(request.ClientId))
            {
                return BadRequest(Error(400, "clientId is required."));
            }

            var sub = _store.Create(request.ClientId, request.DisplayName);
            return Ok(new SuccessResponse<CreateSubscriptionResponse>(
                true, new CreateSubscriptionResponse(sub.ClientId, sub.SubscriptionId, sub.DisplayName)));
        }

        [HttpPost("register")]
        public async Task<ActionResult<BulkResponse<object>>> Register(
            [FromBody] RegisterMonitoredItemsRequest request,
            CancellationToken cancellationToken)
        {
            if (!TryResolve(request.SubscriptionId, request.ClientId, out var sub, out var error))
            {
                return error;
            }

            var hierarchy = await _databricks.GetHierarchyAsync(cancellationToken).ConfigureAwait(false);

            var items = (request.ElementIds ?? Array.Empty<string>()).Select(id =>
            {
                if (string.IsNullOrEmpty(id) || !hierarchy.TryGet(id, out _))
                {
                    return BulkResultItem<object>.NotFound(id, "Object not found");
                }

                sub.MonitoredElements[id] = new SubscriptionStore.MonitoredElement(request.MaxDepth ?? 1);
                return BulkResultItem<object>.Ok(id, null);
            }).ToList();

            return Ok(BulkResponse<object>.Create(items));
        }

        [HttpPost("unregister")]
        public async Task<ActionResult<BulkResponse<object>>> Unregister(
            [FromBody] UnregisterMonitoredItemsRequest request,
            CancellationToken cancellationToken)
        {
            if (!TryResolve(request.SubscriptionId, request.ClientId, out var sub, out var error))
            {
                return error;
            }

            var hierarchy = await _databricks.GetHierarchyAsync(cancellationToken).ConfigureAwait(false);

            // Elements that have disappeared from the metadata since they were registered can still be removed.
            var items = (request.ElementIds ?? Array.Empty<string>()).Select(id =>
                !string.IsNullOrEmpty(id) && (sub.MonitoredElements.TryRemove(id, out _) || hierarchy.TryGet(id, out _))
                    ? BulkResultItem<object>.Ok(id, null)
                    : BulkResultItem<object>.NotFound(id, "Object not found")).ToList();

            return Ok(BulkResponse<object>.Create(items));
        }

        [HttpPost("list")]
        public ActionResult<BulkResponse<SubscriptionDetail>> List([FromBody] ListSubscriptionsRequest request)
        {
            if (string.IsNullOrEmpty(request.ClientId))
            {
                return BadRequest(Error(400, "clientId is required."));
            }

            var items = (request.SubscriptionIds ?? Array.Empty<string>()).Select(id =>
            {
                if (!TryGetOwned(id, request.ClientId, out var sub))
                {
                    return SubscriptionNotFound<SubscriptionDetail>(id);
                }

                var monitored = sub.MonitoredElements
                    .Select(kv => new Dictionary<string, object>
                    {
                        ["elementId"] = kv.Key,
                        ["maxDepth"] = kv.Value.MaxDepth
                    })
                    .ToList();

                return new BulkResultItem<SubscriptionDetail>
                {
                    Success = true,
                    SubscriptionId = id,
                    Result = new SubscriptionDetail(sub.SubscriptionId, monitored, sub.DisplayName)
                };
            }).ToList();

            return Ok(BulkResponse<SubscriptionDetail>.Create(items));
        }

        [HttpPost("delete")]
        public ActionResult<BulkResponse<object>> Delete([FromBody] DeleteSubscriptionsRequest request)
        {
            if (string.IsNullOrEmpty(request.ClientId))
            {
                return BadRequest(Error(400, "clientId is required."));
            }

            var items = (request.SubscriptionIds ?? Array.Empty<string>()).Select(id =>
                TryGetOwned(id, request.ClientId, out _) && _store.Delete(id)
                    ? new BulkResultItem<object> { Success = true, SubscriptionId = id }
                    : SubscriptionNotFound<object>(id)).ToList();

            return Ok(BulkResponse<object>.Create(items));
        }

        /// <summary>
        /// Acknowledges received batches, then returns all pending ones. Returns HTTP 206 if updates were dropped
        /// because the queue overflowed.
        /// </summary>
        [HttpPost("sync")]
        public async Task<ActionResult<SuccessResponse<IReadOnlyList<SyncBatch>>>> Sync(
            [FromBody] SyncRequest request,
            CancellationToken cancellationToken)
        {
            if (!TryResolve(request.SubscriptionId, request.ClientId, out var sub, out var error))
            {
                return error;
            }

            if (request.LastSequenceNumber.HasValue)
            {
                sub.Acknowledge(request.LastSequenceNumber.Value);
            }

            bool complete = await StageNewValuesAsync(sub, cancellationToken).ConfigureAwait(false);

            var body = new SuccessResponse<IReadOnlyList<SyncBatch>>(true, sub.PendingSnapshot());
            return complete ? Ok(body) : StatusCode(StatusCodes.Status206PartialContent, body);
        }

        [HttpPost("stream")]
        public async Task Stream([FromBody] StreamRequest request, CancellationToken cancellationToken)
        {
            if (!TryGetOwned(request.SubscriptionId, request.ClientId, out var sub))
            {
                Response.StatusCode = StatusCodes.Status404NotFound;
                await Response.WriteAsJsonAsync(
                    Error(404, $"Subscription '{request.SubscriptionId}' not found."), cancellationToken)
                    .ConfigureAwait(false);
                return;
            }

            Response.Headers.ContentType = "text/event-stream";
            Response.Headers.CacheControl = "no-cache";
            Response.Headers.Connection = "keep-alive";

            int pollMs = GetStreamPollMs();

            // Only one stream is allowed per subscription, so this token also fires when a later one supersedes us.
            var streamCts = sub.BeginStream();
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, streamCts.Token);
            CancellationToken token = linkedCts.Token;

            try
            {
                // Acknowledge the stream right away: the first poll may have to wait for the warehouse to start.
                await Response.WriteAsync(": stream opened\n\n", token).ConfigureAwait(false);
                await Response.Body.FlushAsync(token).ConfigureAwait(false);

                while (true)
                {
                    try
                    {
                        await StageNewValuesAsync(sub, token).ConfigureAwait(false);
                    }
                    catch (DatabricksException ex)
                    {
                        // The high-water marks didn't advance, so the next poll picks up what this one missed.
                        _logger.LogError(ex, "Polling failed for subscription {SubscriptionId}.", sub.SubscriptionId);
                    }

                    foreach (var batch in sub.PendingSnapshot())
                    {
                        await Response.WriteAsync($"data: {JsonSerializer.Serialize(batch)}\n\n", token)
                            .ConfigureAwait(false);
                        await Response.Body.FlushAsync(token).ConfigureAwait(false);
                        sub.Acknowledge(batch.SequenceNumber);
                    }

                    await Task.Delay(pollMs, token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                // The client disconnected, the subscription was deleted, or a newer stream superseded this one.
            }
            finally
            {
                sub.EndStream(streamCts);
            }
        }

        /// <summary>
        /// Stages the latest value of every monitored variable that is newer than what was already delivered.
        /// Returns false if the queue overflowed.
        /// </summary>
        private async Task<bool> StageNewValuesAsync(
            SubscriptionStore.Subscription sub, CancellationToken cancellationToken)
        {
            await sub.PollLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                if (sub.MonitoredElements.IsEmpty)
                {
                    return true;
                }

                var hierarchy = await _databricks.GetHierarchyAsync(cancellationToken).ConfigureAwait(false);

                var monitored = sub.MonitoredElements
                    .Where(kv => hierarchy.TryGet(kv.Key, out _))
                    .Select(kv => (
                        ElementId: kv.Key,
                        Element: kv.Value,
                        Variables: Isa95Hierarchy.MonitoredVariables(hierarchy.ById[kv.Key], kv.Value.MaxDepth)))
                    .ToList();

                var values = await _databricks.GetCurrentValuesAsync(
                    monitored.SelectMany(m => m.Variables), cancellationToken).ConfigureAwait(false);

                var updates = new List<SyncUpdateEntry>();
                foreach (var (elementId, element, variables) in monitored)
                {
                    foreach (var variable in variables)
                    {
                        if (values.TryGetValue((variable.Subject, variable.VariableName), out var row) &&
                            element.TryAdvance(variable.ElementId, row.Timestamp))
                        {
                            updates.Add(new SyncUpdateEntry(
                                elementId,
                                row.Value,
                                "Good",
                                DatabricksDataService.ToRfc3339(row.Timestamp),
                                variable.ElementId == elementId ? null : variable.ElementId));
                        }
                    }
                }

                return sub.StageBatch(updates);
            }
            finally
            {
                sub.PollLock.Release();
            }
        }

        private bool TryGetOwned(string subscriptionId, string clientId, out SubscriptionStore.Subscription sub) =>
            _store.TryGet(subscriptionId, out sub) && sub.ClientId == clientId;

        private bool TryResolve(
            string subscriptionId, string clientId, out SubscriptionStore.Subscription sub, out ActionResult error)
        {
            sub = null;
            error = null;

            if (string.IsNullOrEmpty(clientId) || string.IsNullOrEmpty(subscriptionId))
            {
                error = BadRequest(Error(400, "clientId and subscriptionId are required."));
                return false;
            }

            if (!TryGetOwned(subscriptionId, clientId, out sub))
            {
                error = NotFound(Error(404, $"Subscription '{subscriptionId}' not found."));
                return false;
            }

            return true;
        }

        private static int GetStreamPollMs() =>
            int.TryParse(Environment.GetEnvironmentVariable("I3X_STREAM_POLL_MS"), out int ms) && ms >= 250 ? ms : 2000;

        private static ErrorResponse Error(int status, string detail) =>
            new(new ErrorDetail(status == 404 ? "Not Found" : "Bad Request", status, detail));

        private static BulkResultItem<T> SubscriptionNotFound<T>(string subscriptionId) =>
            new()
            {
                Success = false,
                SubscriptionId = subscriptionId,
                ResponseDetail = new ErrorDetail("Not Found", 404, "Subscription not found")
            };
    }
}
