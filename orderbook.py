"""
Order book management for maintaining L2 order book state.
Optimized for low latency with efficient data structures.
"""
from typing import Dict, List, Tuple, Optional
import bisect
import time


class OrderBook:
    """
    Maintains an in-memory order book with sorted bids and asks.
    
    Bids: sorted descending (highest price first)
    Asks: sorted ascending (lowest price first)
    
    Optimized for low latency:
    - Uses dict for O(1) price lookups
    - Maintains sorted price lists for best bid/ask retrieval
    """
    
    def __init__(self):
        # Price -> quantity mappings
        self.bids: Dict[float, float] = {}
        self.asks: Dict[float, float] = {}
        
        # Sorted price lists for efficient best bid/ask retrieval
        self._sorted_bids: List[float] = []
        self._sorted_asks: List[float] = []
        
        # Track if we've received a snapshot
        self._has_snapshot = False
    
    def apply_snapshot(self, bids: List[Tuple[float, float]], asks: List[Tuple[float, float]]):
        """
        Apply a full order book snapshot.
        
        Args:
            bids: List of (price, quantity) tuples for bid side
            asks: List of (price, quantity) tuples for ask side
        """
        # Clear existing data
        self.bids.clear()
        self.asks.clear()
        
        # Apply snapshot data
        for price, qty in bids:
            if qty > 0:
                self.bids[price] = qty
        
        for price, qty in asks:
            if qty > 0:
                self.asks[price] = qty
        
        # Rebuild sorted lists
        self._sorted_bids = sorted(self.bids.keys(), reverse=True)  # Descending
        self._sorted_asks = sorted(self.asks.keys())  # Ascending
        
        self._has_snapshot = True
    
    def apply_delta(self, side: str, price: float, quantity: float):
        """
        Apply an incremental update to the order book.
        
        Args:
            side: "bid" or "ask"
            price: Price level
            quantity: New quantity (0 to remove level)
        """
        if not self._has_snapshot:
            # Can't apply deltas without a snapshot
            return
        
        book = self.bids if side.lower() == "bid" else self.asks
        sorted_list = self._sorted_bids if side.lower() == "bid" else self._sorted_asks
        
        if quantity <= 0:
            # Remove level
            if price in book:
                del book[price]
                if price in sorted_list:
                    sorted_list.remove(price)
        else:
            # Update or add level
            is_new = price not in book
            book[price] = quantity
            
            if is_new:
                # Insert in sorted order
                # For small order books (< 100 levels), linear search is often faster
                # due to cache locality, but we use bisect for scalability
                if side.lower() == "bid":
                    # Insert in descending order (highest first)
                    # Find insertion point: first position where price > existing price
                    # Since list is descending, we insert where price > element
                    insert_pos = bisect.bisect_left([-p for p in sorted_list], -price)
                    sorted_list.insert(insert_pos, price)
                else:
                    # Insert in ascending order (lowest first)
                    bisect.insort(sorted_list, price)
    
    def get_best_bid(self) -> Optional[float]:
        """Get the best (highest) bid price."""
        return self._sorted_bids[0] if self._sorted_bids else None
    
    def get_best_ask(self) -> Optional[float]:
        """Get the best (lowest) ask price."""
        return self._sorted_asks[0] if self._sorted_asks else None
    
    def get_spread(self) -> Optional[float]:
        """Calculate the spread (best ask - best bid)."""
        best_bid = self.get_best_bid()
        best_ask = self.get_best_ask()
        
        if best_bid is None or best_ask is None:
            return None
        
        return best_ask - best_bid
    
    def get_best_bid_qty(self) -> Optional[float]:
        """Get the quantity at the best bid."""
        best_bid = self.get_best_bid()
        return self.bids.get(best_bid) if best_bid is not None else None
    
    def get_best_ask_qty(self) -> Optional[float]:
        """Get the quantity at the best ask."""
        best_ask = self.get_best_ask()
        return self.asks.get(best_ask) if best_ask is not None else None
    
    def is_ready(self) -> bool:
        """Check if order book has received a snapshot."""
        return self._has_snapshot
    
    def __repr__(self) -> str:
        best_bid = self.get_best_bid()
        best_ask = self.get_best_ask()
        spread = self.get_spread()
        
        return (f"OrderBook(best_bid={best_bid}, best_ask={best_ask}, "
                f"spread={spread}, bids={len(self.bids)}, asks={len(self.asks)})")
