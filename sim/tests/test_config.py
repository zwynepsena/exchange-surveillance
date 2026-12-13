from collections import Counter

from marketsim import config


def test_same_seed_same_config_and_different_days_differ():
    assert config.sample_day_config(42, 5) == config.sample_day_config(42, 5)
    assert config.sample_day_config(42, 5) != config.sample_day_config(42, 6)
    assert config.sample_day_config(42, 5) != config.sample_day_config(43, 5)


def test_all_days_satisfy_ratio_and_split_rules(tmp_path):
    for day in range(1, 31):
        cfg = config.sample_day_config(42, day)
        assert 0.05 <= cfg["manipulator_account_ratio"] <= 0.10
        assert 120 <= cfg["counts"]["noise"] <= 180
        accounts = [a for t in cfg["traders"] for a in t["accounts"]]
        assert len(accounts) == len(set(accounts)) == cfg["counts"]["accounts"]
        variants = Counter(t["params"].get("variant") for t in cfg["traders"] if t["kind"] in ("wash", "spoofer"))
        levels = [t["params"]["levels"] for t in cfg["traders"] if t["kind"] == "spoofer"]
        rings = [len(t["accounts"]) for t in cfg["traders"] if t["kind"] == "wash"]
        if cfg["split"] == "test":
            continue
        assert set(variants) == {"seen"}, f"gün {day}: görülmemiş varyant eğitim/doğrulamada"
        assert max(levels) == 1, f"gün {day}: layering yalnızca test günlerinde"
        assert max(rings) <= 3


def test_test_days_contain_unseen_variants_and_layering_somewhere():
    cfgs = [config.sample_day_config(42, d) for d in config.TEST_DAYS]
    variants = {t["params"]["variant"] for c in cfgs for t in c["traders"] if t["kind"] in ("wash", "spoofer")}
    assert "layering" in variants and len(variants - {"seen"}) >= 3


def test_yaml_round_trip_is_lossless(tmp_path):
    cfg = config.sample_day_config(42, 26)
    config.write_config(cfg, tmp_path / "c.yaml")
    assert config.read_config(tmp_path / "c.yaml") == cfg
