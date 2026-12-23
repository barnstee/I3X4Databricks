using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace I3X4Databricks.Controllers
{
    [ApiController]
    [Route("v1/objects")]
    public sealed class ObjectsController : ControllerBase
    {
        /// <summary>Type id prefix of ISA-95 container objects, which have no OPC UA type.</summary>
        private const string ContainerTypePrefix = "ISA95:";

        // Containment relationship types and their reverses, matching RelationshipTypesController.
        private static readonly HashSet<string> ForwardContainmentTypes = new(StringComparer.OrdinalIgnoreCase)
        {
            "HasComponent", "HasOrderedComponent", "Organizes", "HasProperty"
        };

        private static readonly HashSet<string> ReverseContainmentTypes = new(StringComparer.OrdinalIgnoreCase)
        {
            "ComponentOf", "OrderedComponentOf", "OrganizedBy", "PropertyOf"
        };

        private readonly DatabricksDataService _databricks;

        public ObjectsController(DatabricksDataService databricks)
        {
            _databricks = databricks;
        }

        [HttpGet]
        public async Task<ActionResult<SuccessResponse<IReadOnlyList<ObjectInstanceResponse>>>> GetObjects(
            [FromQuery] string typeElementId = null,
            [FromQuery] bool includeMetadata = false,
            [FromQuery] bool? root = null,
            CancellationToken cancellationToken = default)
        {
            var hierarchy = await _databricks.GetHierarchyAsync(cancellationToken).ConfigureAwait(false);

            IEnumerable<Isa95Hierarchy.Node> nodes = root == true ? hierarchy.Roots : hierarchy.ById.Values;
            if (!string.IsNullOrEmpty(typeElementId))
            {
                nodes = hierarchy.ById.Values.Where(n =>
                    string.Equals(TypeElementId(n), typeElementId, StringComparison.Ordinal));
            }

            var results = nodes.Select(n => MapNode(n, includeMetadata)).ToList();
            return Ok(new SuccessResponse<IReadOnlyList<ObjectInstanceResponse>>(true, results));
        }

        [HttpPost("list")]
        public async Task<ActionResult<BulkResponse<ObjectInstanceResponse>>> ListObjects(
            [FromBody] GetObjectsRequest request,
            CancellationToken cancellationToken)
        {
            var hierarchy = await _databricks.GetHierarchyAsync(cancellationToken).ConfigureAwait(false);

            return Bulk(request.ElementIds, hierarchy, node => MapNode(node, request.IncludeMetadata));
        }

        [HttpPost("related")]
        public async Task<ActionResult<BulkResponse<List<RelatedObjectResult>>>> QueryRelatedObjects(
            [FromBody] GetRelatedObjectsRequest request,
            CancellationToken cancellationToken)
        {
            // Relationships are directional and must be traversable both ways: forward types lead from a parent
            // to its children, reverse types from a child to its parent. Without a filter, return both.
            string requestedType = request.RelationshipType;
            bool all = string.IsNullOrEmpty(requestedType);
            bool forward = all || ForwardContainmentTypes.Contains(requestedType);
            bool reverse = all || ReverseContainmentTypes.Contains(requestedType);

            var hierarchy = await _databricks.GetHierarchyAsync(cancellationToken).ConfigureAwait(false);

            return Bulk(request.ElementIds, hierarchy, node =>
            {
                var related = new List<RelatedObjectResult>();

                if (forward)
                {
                    related.AddRange(hierarchy.ChildrenOf(node.ElementId).Select(child => new RelatedObjectResult(
                        all ? "HasComponent" : requestedType, MapNode(child, request.IncludeMetadata))));
                }

                if (reverse && hierarchy.ParentOf(node.ElementId) is { } parent)
                {
                    related.Add(new RelatedObjectResult(
                        all ? "ComponentOf" : requestedType, MapNode(parent, request.IncludeMetadata)));
                }

                return related;
            });
        }

        [HttpPost("value")]
        public async Task<ActionResult<BulkResponse<CurrentValueResult>>> QueryValue(
            [FromBody] GetObjectValueRequest request,
            CancellationToken cancellationToken)
        {
            var hierarchy = await _databricks.GetHierarchyAsync(cancellationToken).ConfigureAwait(false);
            var values = await _databricks.GetCurrentValuesAsync(
                FindNodes(hierarchy, request.ElementIds)
                    .SelectMany(n => Isa95Hierarchy.MonitoredVariables(n, request.MaxDepth)),
                cancellationToken).ConfigureAwait(false);

            var items = (request.ElementIds ?? Array.Empty<string>()).Select(id =>
            {
                if (!TryGetNode(hierarchy, id, out var node))
                {
                    return BulkResultItem<CurrentValueResult>.NotFound(id, "Object not found");
                }

                if (node.Kind == Isa95Hierarchy.NodeKind.Variable)
                {
                    return values.TryGetValue((node.Subject, node.VariableName), out var row)
                        ? BulkResultItem<CurrentValueResult>.Ok(id, new CurrentValueResult(
                            false, row.Value, "Good", DatabricksDataService.ToRfc3339(row.Timestamp)))
                        : BulkResultItem<CurrentValueResult>.NotFound(id, "No current value available");
                }

                // Compositions have no value of their own; their variables are returned as components.
                var components = new Dictionary<string, VQT>();
                DateTime latest = DateTime.MinValue;
                foreach (var variable in Isa95Hierarchy.MonitoredVariables(node, request.MaxDepth))
                {
                    if (values.TryGetValue((variable.Subject, variable.VariableName), out var row))
                    {
                        components[variable.ElementId] = ToVqt(row);
                        latest = row.Timestamp > latest ? row.Timestamp : latest;
                    }
                }

                return BulkResultItem<CurrentValueResult>.Ok(id, new CurrentValueResult(
                    true,
                    null,
                    "GoodNoData",
                    DatabricksDataService.ToRfc3339(latest == DateTime.MinValue ? DateTime.UtcNow : latest),
                    request.MaxDepth != 1 && components.Count > 0 ? components : null));
            }).ToList();

            return Ok(BulkResponse<CurrentValueResult>.Create(items));
        }

        /// <summary>
        /// Returns HTTP 206 when the result was limited to the newest I3X_HISTORY_MAX_ROWS readings.
        /// </summary>
        [HttpPost("history")]
        public async Task<ActionResult<BulkResponse<HistoricalValueResult>>> QueryHistory(
            [FromBody] GetObjectHistoryRequest request,
            CancellationToken cancellationToken)
        {
            if (!TryParseTimestamp(request.StartTime, out var start))
            {
                return BadRequest(new ErrorResponse(new ErrorDetail("Bad Request", 400,
                    "startTime is required and must be an RFC 3339 timestamp.")));
            }

            if (!TryParseTimestamp(request.EndTime, out var end))
            {
                return BadRequest(new ErrorResponse(new ErrorDetail("Bad Request", 400,
                    "endTime is required and must be an RFC 3339 timestamp.")));
            }

            var hierarchy = await _databricks.GetHierarchyAsync(cancellationToken).ConfigureAwait(false);
            var (rows, truncated) = await _databricks.GetHistoryAsync(
                FindNodes(hierarchy, request.ElementIds)
                    .SelectMany(n => Isa95Hierarchy.DescendantVariables(n, request.MaxDepth)),
                start,
                end,
                cancellationToken).ConfigureAwait(false);

            // The rows arrive newest first, and grouping preserves that order.
            var series = rows.GroupBy(r => (r.Subject, r.Name))
                             .ToDictionary(g => g.Key, g => (IReadOnlyList<VQT>)g.Select(ToVqt).ToList());

            var response = BulkResponse<HistoricalValueResult>.Create(BulkItems(request.ElementIds, hierarchy, node =>
            {
                if (node.Kind == Isa95Hierarchy.NodeKind.Variable)
                {
                    return new HistoricalValueResult(false,
                        series.GetValueOrDefault((node.Subject, node.VariableName), Array.Empty<VQT>()));
                }

                var components = new Dictionary<string, object>();
                foreach (var variable in Isa95Hierarchy.DescendantVariables(node, request.MaxDepth))
                {
                    if (series.TryGetValue((variable.Subject, variable.VariableName), out var values))
                    {
                        components[variable.ElementId] = new HistoricalValueResult(false, values);
                    }
                }

                return new HistoricalValueResult(
                    true, Array.Empty<VQT>(), components.Count > 0 ? components : null);
            }));

            return truncated ? StatusCode(StatusCodes.Status206PartialContent, response) : Ok(response);
        }

        private ActionResult<BulkResponse<T>> Bulk<T>(
            string[] elementIds, Isa95Hierarchy hierarchy, Func<Isa95Hierarchy.Node, T> map) =>
            Ok(BulkResponse<T>.Create(BulkItems(elementIds, hierarchy, map)));

        private static List<BulkResultItem<T>> BulkItems<T>(
            string[] elementIds, Isa95Hierarchy hierarchy, Func<Isa95Hierarchy.Node, T> map) =>
            (elementIds ?? Array.Empty<string>()).Select(id => TryGetNode(hierarchy, id, out var node)
                ? BulkResultItem<T>.Ok(id, map(node))
                : BulkResultItem<T>.NotFound(id, "Object not found")).ToList();

        private static IEnumerable<Isa95Hierarchy.Node> FindNodes(Isa95Hierarchy hierarchy, string[] elementIds)
        {
            foreach (string id in elementIds ?? Array.Empty<string>())
            {
                if (TryGetNode(hierarchy, id, out var node))
                {
                    yield return node;
                }
            }
        }

        private static bool TryGetNode(Isa95Hierarchy hierarchy, string id, out Isa95Hierarchy.Node node) =>
            hierarchy.TryGet(id ?? string.Empty, out node);

        /// <summary>
        /// Variables are typed by their namespace-qualified OPC UA DataType, containers by their ISA-95 level
        /// (e.g. "ISA95:Site"). Both match the ids returned by ObjectTypesController.
        /// </summary>
        private static string TypeElementId(Isa95Hierarchy.Node node) =>
            node.Kind == Isa95Hierarchy.NodeKind.Variable
                ? ObjectTypeId.Build(node.NamespaceUri, node.TypeToken)
                : ContainerTypePrefix + node.Level;

        private static ObjectInstanceResponse MapNode(Isa95Hierarchy.Node node, bool includeMetadata)
        {
            string typeId = TypeElementId(node);
            return new ObjectInstanceResponse(
                node.ElementId,
                node.DisplayName,
                typeId,
                node.IsContainer,
                node.ParentId,
                false,
                includeMetadata
                    ? new ObjectInstanceMetadata(
                        TypeNamespaceUri: string.IsNullOrEmpty(node.NamespaceUri) ? null : node.NamespaceUri,
                        SourceTypeId: typeId)
                    : null);
        }

        private static VQT ToVqt(TelemetryRow row) =>
            new(row.Value, "Good", DatabricksDataService.ToRfc3339(row.Timestamp));

        private static bool TryParseTimestamp(string value, out DateTimeOffset timestamp) =>
            DateTimeOffset.TryParse(value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out timestamp);
    }
}
