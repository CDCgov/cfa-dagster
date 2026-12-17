import dagster as dg


@dg.asset
def example():
    return 1


defs = dg.Definitions(assets=[example])
