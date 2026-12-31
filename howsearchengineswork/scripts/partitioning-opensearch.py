"""Draw how an OpenSearch routing value selects one shard."""

from grid import Grid


grid = Grid(14, "opensearch")
grid.panel(2, 5, 17, ("checkout",), "routing value")
grid.arrow((19, 6), (22, 6))
grid.panel(23, 5, 8, ("hash",))
grid.arrow((31, 6), (34, 6))
grid.panel(35, 2, 23, ("× no request",), "shard", state="dashed")
grid.panel(35, 5, 23, ("✓ full query runs",), "selected shard", state="active")
grid.panel(35, 8, 23, ("× no request",), "shard", state="dashed")
grid.caption("The hash picks one shard before any request is sent.")
grid.save("partitioning-opensearch")
