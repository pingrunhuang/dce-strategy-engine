def same_gateway_routes(mapping):
    """Build strict route config for tests whose MD and TD endpoints are identical."""
    routes = {}
    for gateway, entries in mapping.items():
        for entry in entries:
            if isinstance(entry, (list, tuple)):
                symbol, tick_size = entry
            else:
                symbol, tick_size = entry, None
            route = {
                "md": {"gateway": gateway, "symbol": symbol},
                "td": {"gateway": gateway, "symbol": symbol},
            }
            if tick_size is not None:
                route["tick_size"] = tick_size
            routes[symbol] = route
    return routes
