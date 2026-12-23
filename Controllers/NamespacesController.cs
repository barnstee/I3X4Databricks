using Microsoft.AspNetCore.Mvc;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace I3X4Databricks.Controllers
{
    [ApiController]
    [Route("v1/namespaces")]
    public sealed class NamespacesController : ControllerBase
    {
        private readonly DatabricksDataService _databricks;

        public NamespacesController(DatabricksDataService databricks)
        {
            _databricks = databricks;
        }

        [HttpGet]
        public async Task<ActionResult<SuccessResponse<IReadOnlyList<Namespace>>>> GetNamespaces(
            CancellationToken cancellationToken)
        {
            var hierarchy = await _databricks.GetHierarchyAsync(cancellationToken).ConfigureAwait(false);

            var results = hierarchy.ById.Values
                .Select(n => n.NamespaceUri)
                .Where(uri => !string.IsNullOrEmpty(uri) && uri != Isa95Hierarchy.Isa95NamespaceUri)
                .Distinct()
                .OrderBy(uri => uri, StringComparer.Ordinal)
                .Select(uri => new Namespace(uri, Isa95Hierarchy.NamespaceShortName(uri)))
                .ToList();

            // Always advertise the synthetic namespace that the ISA-95 container object types belong to, so
            // every object type resolves to a declared namespace.
            results.Add(new Namespace(Isa95Hierarchy.Isa95NamespaceUri, "ISA95"));

            return Ok(new SuccessResponse<IReadOnlyList<Namespace>>(true, results));
        }
    }
}
