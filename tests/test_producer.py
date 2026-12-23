import producer


def test_timepoint_is_saved_and_loaded(tmp_path, monkeypatch):
    monkeypatch.setattr(producer, "STATE_FILE", tmp_path / "state" / "timepoint.json")
    assert producer.load_timepoint() is None
    producer.save_timepoint(123779592)
    assert producer.load_timepoint() == 123779592