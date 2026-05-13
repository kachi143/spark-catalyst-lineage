from lineage_tracker.parser import CatalystPlanParser


def test_extract_operations():
    plan = """
    Project [customer_id#12, account_id#45]
    +- Filter (active_flag#18 = Y)
       +- Join Inner, (customer_id#12 = customer_id#44)
          :- Relation bronze.customer_raw
          +- Relation bronze.account_raw
    """
    parser = CatalystPlanParser()
    result = parser.parse(plan)

    assert "Project" in result["operations"]
    assert "Filter" in result["operations"]
    assert "Join" in result["operations"]
    assert "customer_id" in result["columns"]
    assert "account_id" in result["columns"]


def test_extract_sources():
    plan = """
    Project [customer_id#12]
    +- Relation bronze.customer_raw
    +- Relation bronze.account_raw
    """
    parser = CatalystPlanParser()
    sources = parser.extract_sources(plan)

    assert "bronze.customer_raw" in sources
    assert "bronze.account_raw" in sources
