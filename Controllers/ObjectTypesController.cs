using Microsoft.AspNetCore.Mvc;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace I3X4Databricks.Controllers
{
    [ApiController]
    [Route("v1/objecttypes")]
    public sealed class ObjectTypesController : ControllerBase
    {
        // Container objects carry a typeElementId of "ISA95:<Level>", so every level that Isa95Hierarchy can
        // synthesize must be registered here.
        private static readonly string[] Isa95Levels =
            { "Enterprise", "Site", "Area", "Line", "Workcell", "Namespace", "Asset", "Folder" };

        private readonly DatabricksDataService _databricks;

        public ObjectTypesController(DatabricksDataService databricks)
        {
            _databricks = databricks;
        }

        [HttpGet]
        public async Task<ActionResult<SuccessResponse<IReadOnlyList<ObjectTypeResponse>>>> GetObjectTypes(
            [FromQuery] string namespaceUri = null,
            CancellationToken cancellationToken = default)
        {
            var types = await GetTypesAsync(cancellationToken).ConfigureAwait(false);

            IReadOnlyList<ObjectTypeResponse> results = types
                .Where(t => string.IsNullOrEmpty(namespaceUri) ||
                            string.Equals(t.NamespaceUri, namespaceUri, StringComparison.Ordinal))
                .ToList();

            return Ok(new SuccessResponse<IReadOnlyList<ObjectTypeResponse>>(true, results));
        }

        [HttpPost("query")]
        public async Task<ActionResult<BulkResponse<ObjectTypeResponse>>> QueryByElementId(
            [FromBody] GetObjectTypesRequest request,
            CancellationToken cancellationToken)
        {
            var byId = (await GetTypesAsync(cancellationToken).ConfigureAwait(false)).ToDictionary(t => t.ElementId);

            var items = (request.ElementIds ?? Array.Empty<string>()).Select(id =>
                byId.TryGetValue(id ?? string.Empty, out var type)
                    ? BulkResultItem<ObjectTypeResponse>.Ok(id, type)
                    : BulkResultItem<ObjectTypeResponse>.NotFound(id, "Object type not found")).ToList();

            return Ok(BulkResponse<ObjectTypeResponse>.Create(items));
        }

        // A type is a distinct OPC UA DataType within a namespace. Types are derived from the same variable nodes
        // as the objects, so the ids always match each object's typeElementId.
        private async Task<IEnumerable<ObjectTypeResponse>> GetTypesAsync(CancellationToken cancellationToken)
        {
            var hierarchy = await _databricks.GetHierarchyAsync(cancellationToken).ConfigureAwait(false);

            return hierarchy.ById.Values
                .Where(n => n.Kind == Isa95Hierarchy.NodeKind.Variable)
                .Select(n => (n.NamespaceUri, n.TypeToken))
                .Distinct()
                .Select(t => new ObjectTypeResponse(
                    ObjectTypeId.Build(t.NamespaceUri, t.TypeToken),
                    t.TypeToken,
                    t.NamespaceUri,
                    t.TypeToken,
                    new Dictionary<string, object>()))
                .Concat(Isa95Levels.Select(level => new ObjectTypeResponse(
                    "ISA95:" + level,
                    level,
                    Isa95Hierarchy.Isa95NamespaceUri,
                    "ISA95:" + level,
                    new Dictionary<string, object>())));
        }
    }
}
