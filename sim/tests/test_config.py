from collections import Counter

import yaml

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
        assert set(variants) == {"seen"}, f"day {day}: unseen variant in train/val"
        assert max(levels) == 1, f"day {day}: layering only on test days"
        assert max(rings) <= 3


def test_test_days_guarantee_minimum_unseen_spoof_variants():
    for seed in (42, 7, 1234):
        cfgs = [config.sample_day_config(seed, d) for d in config.TEST_DAYS]
        counts = Counter(t["params"]["variant"] for c in cfgs for t in c["traders"] if t["kind"] == "spoofer")
        assert counts["layering"] >= 5 and all(counts[v] >= 3 for v in ("thin", "huge", "short", "long")), counts
        for c in cfgs:
            layering = [t for t in c["traders"] if t["kind"] == "spoofer" and t["params"]["variant"] == "layering"]
            assert layering and all(2 <= t["params"]["levels"] <= 4 for t in layering), c["symbol"]


def test_train_and_val_configs_are_unchanged_by_the_test_split_rules():
    # SHA-256 of the YAML for seed 42, taken before the test-day variant guarantee was added (decision 9).
    import hashlib
    for day, expected in TRAIN_VAL_SHA256.items():
        text = yaml.safe_dump(config.sample_day_config(42, day), sort_keys=False, allow_unicode=True)
        assert hashlib.sha256(text.encode()).hexdigest() == expected, f"day {day}"


def test_yaml_round_trip_is_lossless(tmp_path):
    cfg = config.sample_day_config(42, 26)
    config.write_config(cfg, tmp_path / "c.yaml")
    assert config.read_config(tmp_path / "c.yaml") == cfg


# Seed 42, days 1-25, as generated before decision 9 (same bytes as the configs in that dataset).
TRAIN_VAL_SHA256 = {
    1: "0f5854e325ada7db25615ef8919290c317935f34ddd29eb09610c1bf548c3f56",
    2: "25aae592a08243beaf3350a1a271501e2860ee94c10c4c1f2ab58c33d4882a3f",
    3: "d6eedec1edadd49fbb1f3089ad331b04987b9fec95a8b831e34dcfb71e7fa0dd",
    4: "4aac2eec8939ba9833d5810fcc60b6739512e0119487ae7a5cd4782e7e931828",
    5: "f079c05cf12e89504cf9117cbf790932cb034faf873034994d45e042f553e0e1",
    6: "a18cd51e0605aa290c3bc2e3e72e1249418d905326203bdf4e5244f0551fd3f4",
    7: "50af1600b0bafc33b913f4cc0a9ce7e723333a9c4704c1ad62f85faf0d31dadb",
    8: "85acc18626f544ec949276beaf3fb3845466a95cf56683717dc41e6c64800fed",
    9: "a5a3b975b32c150b201219d4ad9030e85cdebee6e37f7e86406f16373fcd9ae0",
    10: "342a7391b115a868282873782b4a009e58b3c56a135a71533940bdce10c3ec1a",
    11: "785df1f906fc5d6d7fcc54d7358b3a0ffc70436db58236135e2475a11022aa95",
    12: "cf7d23f6e54732d516cd72dba2a95824767a4b2de4b8397db879695197039525",
    13: "4e641f5a78a771e440224e378bc824f82041bb2771a434699b482f3bbd2fb60f",
    14: "d7cd6d20c354ac21545812528102259086c8535a2c8f0c91b0b9390947ec4b64",
    15: "b572f5a0d927a27c73c00b85711598575479f1b36d9aa8cbde0088b64f837e03",
    16: "fa86448609ba80996d2200f6d039aef07834c0553888f03fd02add4dfd6b0e5a",
    17: "251435153c31b2dc6ac0274a4edfb663a9b180d005983f8ad06712946adc044d",
    18: "bf88e843a0aa0bf164300ba7a1c1fed0f080b6a431143f8a107b6373a98c53c2",
    19: "295ed8b6991284a4551a543222e38d3fb71536cb8e94c0abe5968e4f621d8e50",
    20: "4244524a4d074bb4af422fb89a1a4cb8df4e8a12c0c54af4e230d696009a31d0",
    21: "62e00377dfec93380af36b8b1056b3715137b6fd11a48da9791f4dee94b4898d",
    22: "76c5658f7da17030ef5a5759cf2dfee4b977dcb73d964a3bbe83b355b56fc45b",
    23: "bf6811e0134e8195e6fa7a74d486c8eb395607b18b07d39f9f21784c28cf801d",
    24: "b2fb8475da34fbfb380e54e2e63f8ea43930c84a42da3dce4258aabe09b0eba4",
    25: "082b3e165a4259ee418876be96dded01af5498966230c5bb666fee1380fa8982",
}
