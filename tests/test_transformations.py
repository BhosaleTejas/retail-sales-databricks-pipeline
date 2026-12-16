"""Unit tests for Retail Sales business-rule transformations."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from retail_pipeline.transformations import (
    classify_customer_segment,
    classify_price_quality,
    classify_product_category_name,
    classify_transaction_type,
    get_rejection_reasons,
)


def test_classify_product_category_name():
    assert classify_product_category_name(None) == "Unclassified"
    assert classify_product_category_name("   ") == "Unclassified"
    assert classify_product_category_name("DOTCOM POSTAGE") == "Non-Merchandise"
    assert classify_product_category_name("JUMBO BAG RED RETROSPOT") == "Bags & Accessories"
    assert classify_product_category_name("WHITE HANGING HEART T-LIGHT HOLDER") == "Home Decor"
    assert classify_product_category_name("REGENCY CAKESTAND 3 TIER") == "Home & Kitchen"
    assert classify_product_category_name("ASSORTED COLOUR BIRD ORNAMENT") == "Home Decor"
    assert classify_product_category_name("RANDOM WIDGET XYZ") == "Other Products"


def test_classify_transaction_type():
    assert classify_transaction_type(6) == "SALE"
    assert classify_transaction_type(-2) == "RETURN"


def test_classify_price_quality():
    assert classify_price_quality(None) == "MISSING_PRICE"
    assert classify_price_quality(0.0) == "ZERO_PRICE"
    assert classify_price_quality(-11062.06) == "NEGATIVE_PRICE"
    assert classify_price_quality(2.55) == "VALID_PRICE"


def test_classify_customer_segment():
    assert classify_customer_segment(6000.0, 4) == "VIP / High-Value"
    assert classify_customer_segment(1200.0, 12) == "VIP / High-Value"
    assert classify_customer_segment(1500.0, 2) == "Loyal / Mid-Value"
    assert classify_customer_segment(250.0, 1) == "Standard / Low-Value"
    assert classify_customer_segment(-50.0, 1) == "Net-Return / Inactive"


def test_get_rejection_reasons():
    assert get_rejection_reasons("536365", "85123A", True, 6, 2.55) == []
    # Reproduces the exact 2 bad-debt records in OnlineRetail.csv (A563186, A563187)
    assert get_rejection_reasons("A563186", "B", True, 1, -11062.06) == ["Invalid UnitPrice"]
    assert get_rejection_reasons("", "", False, 0, None) == [
        "Missing InvoiceNo",
        "Missing StockCode",
        "Invalid InvoiceDate",
        "Zero Quantity",
        "Invalid UnitPrice",
    ]
