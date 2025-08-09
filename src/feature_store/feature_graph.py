import time
import hashlib
from typing import Dict, Deque, Tuple, Optional
from collections import deque
import networkx as nx


# Rolling graph per symbol, edges expire after WINDOW_S
WINDOW_S = 60
REPEAT_PAIR_S = 10  # “repeat quickly” window

def _now_ms() -> int:
    return int(time.time() * 1000)

def _stable_id(symbol: str, ts_ms: int, price: float, qty: float, role: str) -> str:
    """
    Deterministic pseudo-counterparty ID derived from trade attributes.
    NOTE: This is a simulation because Binance does not expose party IDs.
    It’s stable *enough* within short windows to generate useful graph signals.
    """
    s = f"{symbol}|{int(ts_ms/1000)}|{round(price, 2)}|{round(qty, 5)}|{role}"
    return hashlib.blake2b(s.encode("utf-8"), digest_size=8).hexdigest()

class RollingGraph:
    """
    Maintains a 60s interaction graph per symbol.
    Nodes: pseudo-IDs (maker/taker)
    Edges: undirected maker—taker with last-seen timestamp
    """
    def __init__(self, window_s: int = WINDOW_S):
        self.window_ms = window_s * 1000
        self.G: nx.Graph = nx.Graph()
        self.edges: Deque[Tuple[str, str, int]] = deque()  # (u, v, ts_ms)
        # recent pair cache for repeat detection
        self.last_pair_ts: Dict[Tuple[str, str], int] = {}

    def add_trade(self, maker_id: str, taker_id: str, ts_ms: int):
        u, v = sorted((maker_id, taker_id))
        self.G.add_node(u)
        self.G.add_node(v)
        self.G.add_edge(u, v, ts_ms=ts_ms)
        self.edges.append((u, v, ts_ms))
        self.last_pair_ts[(u, v)] = ts_ms
        self._evict(ts_ms)

    def _evict(self, now_ms: int):
        cutoff = now_ms - self.window_ms
        # Evict old edges
        while self.edges and self.edges[0][2] < cutoff:
            u, v, _ = self.edges.popleft()
            # Guard: only remove if the stored edge matches the oldest we pop
            if self.G.has_edge(u, v):
                ts = self.G[u][v].get("ts_ms", 0)
                if ts < cutoff:
                    self.G.remove_edge(u, v)
                    # clean isolated nodes
                    if self.G.degree(u) == 0: self.G.remove_node(u)
                    if self.G.degree(v) == 0: self.G.remove_node(v)
        # Clean stale last_pair_ts
        stale_keys = [k for k, t in self.last_pair_ts.items() if t < cutoff]
        for k in stale_keys:
            self.last_pair_ts.pop(k, None)

    def degree_centrality(self, node: str) -> Optional[float]:
        n = self.G.number_of_nodes()
        if n <= 1 or node not in self.G: 
            return 0.0
        # deg centrality = deg(v)/(n-1)
        return self.G.degree(node) / (n - 1)

    def edge_count(self) -> int:
        return self.G.number_of_edges()

    def is_repeat_pair(self, maker_id: str, taker_id: str, ts_ms: int, window_s: int = REPEAT_PAIR_S) -> bool:
        u, v = sorted((maker_id, taker_id))
        last = self.last_pair_ts.get((u, v))
        return bool(last and (ts_ms - last) <= window_s * 1000)

class GraphFeatures:
    """
    Interface used by Feature Store to update per-symbol graphs and compute features.
    """
    def __init__(self):
        self.by_symbol: Dict[str, RollingGraph] = {}

    def update_and_features(
        self, symbol: str, ts_ms: int, price: float, qty: float, is_buyer_maker: bool
    ) -> Dict[str, float]:
        # Generate pseudo IDs (maker vs taker)
        maker_id = _stable_id(symbol, ts_ms, price, qty, role="maker")
        taker_id = _stable_id(symbol, ts_ms, price, qty, role="taker")

        # Map maker/taker using Binance semantics:
        # is_buyer_maker == True → buyer is the maker; else seller is maker (buyer is taker)
        # For graph signals, the direction isn’t used (undirected), but repeat detection uses the pair identity.
        rg = self.by_symbol.get(symbol)
        if rg is None:
            rg = self.by_symbol[symbol] = RollingGraph()

        rg.add_trade(maker_id=maker_id, taker_id=taker_id, ts_ms=ts_ms)

        deg_cent_maker = rg.degree_centrality(maker_id)
        deg_cent_taker = rg.degree_centrality(taker_id)
        repeat_pair_10s = 1.0 if rg.is_repeat_pair(maker_id, taker_id, ts_ms) else 0.0
        edges = rg.edge_count()

        return {
            "deg_cent_maker_60s": float(deg_cent_maker or 0.0),
            "deg_cent_taker_60s": float(deg_cent_taker or 0.0),
            "edge_count_60s": float(edges),
            "repeat_pair_10s": repeat_pair_10s,
        }
