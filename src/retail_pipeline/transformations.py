"""Pure Python business-rule helpers for the Retail Sales Medallion Pipeline.

These functions mirror the exact PySpark column expressions used in the
Databricks Silver and Gold notebooks so that core business rules can be
unit-tested locally with pytest without requiring a Spark cluster.
"""

import re
from typing import List, Optional


CATEGORY_RULES = [
    ("Non-Merchandise", re.compile(r"POSTAGE|CARRIAGE|BANK CHARGES|DOTCOM POSTAGE")),
    ("Stationery", re.compile(r"PENCIL|PEN |PENS|NOTEBOOK|NOTEPAD|LETTER|CARD|ENVELOPE|RULER")),
    ("Jewelry & Accessories", re.compile(r"NECKLACE|NECKL|BRACELET|EARRING|KEY RING|KEYRING|JEWELLERY|JEWELRY")),
    ("Bags & Accessories", re.compile(r"JUMBO BAG|LUNCH BAG|TOTE|PURSE|WALLET|SHOPPER BAG|HANDBAG")),
    ("Party & Celebrations", re.compile(r"BALLOON|BUNTING|PARTY|CONFETTI|BIRTHDAY|CELEBRATION")),
    ("Home & Kitchen", re.compile(r"CAKE|KITCHEN|TEA |COFFEE|JAM|JAR|CUTLERY|PLATE|BOWL|MUG|CUP")),
    ("Home Decor", re.compile(r"HEART|ORNAMENT|T-LIGHT|CANDLE|GARLAND|WREATH|FRAME|DECORATION|HOLDER|FLOWER|VASE")),
]


def classify_product_category_name(description: Optional[str]) -> str:
    """Assign a rule-based product category from a raw product description."""
    if description is None or description.strip() == "":
        return "Unclassified"
    desc_upper = description.strip().upper()
    for category, pattern in CATEGORY_RULES:
        if pattern.search(desc_upper):
            return category
    return "Other Products"


def classify_transaction_type(quantity: int) -> str:
    """Classify a transaction as RETURN when Quantity < 0, otherwise SALE."""
    return "RETURN" if quantity < 0 else "SALE"


def classify_price_quality(unit_price: Optional[float]) -> str:
    """Classify unit price quality into MISSING_PRICE, ZERO_PRICE, NEGATIVE_PRICE, or VALID_PRICE."""
    if unit_price is None:
        return "MISSING_PRICE"
    if unit_price == 0:
        return "ZERO_PRICE"
    if unit_price < 0:
        return "NEGATIVE_PRICE"
    return "VALID_PRICE"


def classify_customer_segment(net_revenue: float, total_orders: int) -> str:
    """Segment customers by lifetime net revenue and order frequency."""
    if net_revenue >= 5000 or total_orders >= 10:
        return "VIP / High-Value"
    if net_revenue >= 1000 or total_orders >= 3:
        return "Loyal / Mid-Value"
    if net_revenue > 0:
        return "Standard / Low-Value"
    return "Net-Return / Inactive"


def get_rejection_reasons(
    invoice_no: Optional[str],
    stock_code: Optional[str],
    invoice_date_valid: bool,
    quantity: Optional[int],
    unit_price: Optional[float],
) -> List[str]:
    """Return a list of Silver validation failure reasons for a transaction row."""
    reasons: List[str] = []
    if invoice_no is None or invoice_no.strip() == "":
        reasons.append("Missing InvoiceNo")
    if stock_code is None or stock_code.strip() == "":
        reasons.append("Missing StockCode")
    if not invoice_date_valid:
        reasons.append("Invalid InvoiceDate")
    if quantity is None:
        reasons.append("Invalid Quantity")
    elif quantity == 0:
        reasons.append("Zero Quantity")
    if unit_price is None or unit_price < 0:
        reasons.append("Invalid UnitPrice")
    return reasons
