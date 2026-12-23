import pyarrow.parquet as pq

import consumer


def make_event(status="active", detail=None, overdue=False, created="2015-01-01",
               last_accounts="micro-entity", etag="e1", number="01234567"):
    data = {
        "company_name": "TEST LTD",
        "company_status": status,
        "date_of_creation": created,
        "accounts": {"overdue": overdue, "last_accounts": {"type": last_accounts}},
        "registered_office_address": {"locality": "Leeds", "postal_code": "LS1 1AA"},
        "sic_codes": ["62020"],
        "type": "ltd",
        "etag": etag,
    }
    if detail:
        data["company_status_detail"] = detail
    return {
        "resource_id": number,
        "data": data,
        "event": {"timepoint": 100, "published_at": "2026-12-23T11:35:00", "type": "changed"},
    }


def test_liquidation_with_overdue_accounts_is_high():
    row = consumer.flatten(make_event(status="liquidation", overdue=True), 0, 0)
    assert row["risk_score"] == 85
    assert row["risk_band"] == "High"


def test_strike_off_with_overdue_accounts_is_high():
    row = consumer.flatten(make_event(detail="active-proposal-to-strike-off", overdue=True), 0, 0)
    assert row["risk_score"] == 55
    assert row["risk_band"] == "High"


def test_strike_off_alone_is_medium():
    row = consumer.flatten(make_event(detail="active-proposal-to-strike-off"), 0, 0)
    assert row["risk_score"] == 30
    assert row["risk_band"] == "Medium"


def test_new_dormant_company_is_low():
    row = consumer.flatten(make_event(created="2026-01-01", last_accounts="dormant"), 0, 0)
    assert row["risk_score"] == 15
    assert row["risk_band"] == "Low"


def test_dissolved_company_is_closed():
    row = consumer.flatten(make_event(status="dissolved"), 0, 0)
    assert row["risk_band"] == "Closed"


def test_missing_fields_do_not_break_the_consumer():
    event = make_event()
    for key in ("accounts", "registered_office_address", "sic_codes", "date_of_creation"):
        del event["data"][key]
    row = consumer.flatten(event, 2, 7)
    assert row["sic_code"] is None
    assert row["age_years"] is None
    assert row["risk_band"] == "Low"


def test_save_batch_drops_duplicate_events_and_writes_alerts(tmp_path, monkeypatch):
    monkeypatch.setattr(consumer, "OUT_DIR", tmp_path / "events")
    monkeypatch.setattr(consumer, "ALERTS_FILE", tmp_path / "alerts.csv")
    rows = [
        consumer.flatten(make_event(status="liquidation", etag="same"), 0, 0),
        consumer.flatten(make_event(status="liquidation", etag="same"), 0, 1),
        consumer.flatten(make_event(etag="other", number="07654321"), 1, 0),
    ]
    consumer.save_batch(rows)

    files = list((tmp_path / "events").glob("*.parquet"))
    assert len(files) == 1
    assert pq.read_table(files[0]).num_rows == 2
    alerts = (tmp_path / "alerts.csv").read_text().splitlines()
    assert len(alerts) == 2  # header and one alert