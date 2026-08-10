# CHANGE_SUMMARY
# 2026-08-10  qa-agent
#   - Added hardening tests for trailing-stop activation thresholds,
#     update_stop_plan trigger reset, reduce_only propagation, and short-side
#     trailing behaviour.
# WHY: The initial suite covered basic ratcheting but not activation gates or
#      plan-replacement edge cases found during final QA.

from execution_kernel.lifecycle.stop_sync import StopSyncEngine
from execution_kernel.types import (
    Direction,
    StopLevel,
    StopPlan,
    TargetLevel,
    TargetPlan,
    TrailingConfig,
)


def test_long_stop_triggers_below_price():
    engine = StopSyncEngine()
    plan = StopPlan(levels=[StopLevel(qty=10, price=44900.0, type="STOP")])
    engine.register_slot("slot_1", plan, None, 45000.0, Direction.LONG)

    actions = engine.on_price("slot_1", 44850.0)
    assert len(actions) == 1
    assert actions[0].action_type == "STOP"
    assert actions[0].price == 44900.0

def test_long_target_triggers_above_price():
    engine = StopSyncEngine()
    plan = TargetPlan(levels=[TargetLevel(qty=10, price=45100.0, type="LIMIT")])
    engine.register_slot("slot_1", None, plan, 45000.0, Direction.LONG)

    actions = engine.on_price("slot_1", 45150.0)
    assert len(actions) == 1
    assert actions[0].action_type == "TARGET"
    assert actions[0].price == 45100.0

def test_short_stop_triggers_above_price():
    engine = StopSyncEngine()
    plan = StopPlan(levels=[StopLevel(qty=10, price=45100.0, type="STOP")])
    engine.register_slot("slot_1", plan, None, 45000.0, Direction.SHORT)

    actions = engine.on_price("slot_1", 45200.0)
    assert len(actions) == 1
    assert actions[0].action_type == "STOP"
    assert actions[0].price == 45100.0

def test_short_target_triggers_below_price():
    engine = StopSyncEngine()
    plan = TargetPlan(levels=[TargetLevel(qty=10, price=44800.0, type="LIMIT")])
    engine.register_slot("slot_1", None, plan, 45000.0, Direction.SHORT)

    actions = engine.on_price("slot_1", 44750.0)
    assert len(actions) == 1
    assert actions[0].action_type == "TARGET"
    assert actions[0].price == 44800.0

def test_already_triggered_not_retriggered():
    engine = StopSyncEngine()
    plan = StopPlan(levels=[StopLevel(qty=10, price=44900.0, type="STOP")])
    engine.register_slot("slot_1", plan, None, 45000.0, Direction.LONG)

    actions = engine.on_price("slot_1", 44850.0)
    assert len(actions) == 1

    actions2 = engine.on_price("slot_1", 44800.0)
    assert len(actions2) == 0

def test_multi_target_levels():
    engine = StopSyncEngine()
    plan = TargetPlan(levels=[
        TargetLevel(qty=5, price=45100.0, type="LIMIT"),
        TargetLevel(qty=5, price=45200.0, type="LIMIT"),
    ])
    engine.register_slot("slot_1", None, plan, 45000.0, Direction.LONG)

    actions = engine.on_price("slot_1", 45150.0)
    assert len(actions) == 1
    assert actions[0].level_idx == 0
    assert actions[0].price == 45100.0

    actions2 = engine.on_price("slot_1", 45250.0)
    assert len(actions2) == 1
    assert actions2[0].level_idx == 1
    assert actions2[0].price == 45200.0

def test_trailing_stop_ratchets_long():
    engine = StopSyncEngine()
    trail = TrailingConfig(distance=100.0)
    plan = StopPlan(levels=[StopLevel(qty=10, price=44900.0, type="STOP", trailing=trail)])
    engine.register_slot("slot_1", plan, None, 45000.0, Direction.LONG)

    # Price rises to 45100, new trailing stop should be 45000
    engine.on_price("slot_1", 45100.0)

    # Price drops to 45050, no trigger yet
    actions = engine.on_price("slot_1", 45050.0)
    assert len(actions) == 0

    # Price drops to 44950, which is below 45000
    actions2 = engine.on_price("slot_1", 44950.0)
    assert len(actions2) == 1
    assert actions2[0].price == 45000.0

def test_deregister_slot_clears_state():
    engine = StopSyncEngine()
    plan = StopPlan(levels=[StopLevel(qty=10, price=44900.0, type="STOP")])
    engine.register_slot("slot_1", plan, None, 45000.0, Direction.LONG)

    engine.deregister_slot("slot_1")
    actions = engine.on_price("slot_1", 44850.0)
    assert len(actions) == 0

def test_update_stop_plan_replaces_levels():
    engine = StopSyncEngine()
    plan1 = StopPlan(levels=[StopLevel(qty=10, price=44900.0, type="STOP")])
    engine.register_slot("slot_1", plan1, None, 45000.0, Direction.LONG)

    plan2 = StopPlan(levels=[StopLevel(qty=10, price=44950.0, type="STOP")])
    engine.update_stop_plan("slot_1", plan2)

    # Price drops to 44960, no trigger on plan2
    actions = engine.on_price("slot_1", 44960.0)
    assert len(actions) == 0

    # Price drops to 44940, triggers plan2
    actions2 = engine.on_price("slot_1", 44940.0)
    assert len(actions2) == 1
    assert actions2[0].price == 44950.0


def test_update_stop_plan_clears_prior_trigger():
    engine = StopSyncEngine()
    plan1 = StopPlan(levels=[StopLevel(qty=10, price=44900.0, type="STOP")])
    engine.register_slot("slot_1", plan1, None, 45000.0, Direction.LONG)

    # Trigger the original level
    assert len(engine.on_price("slot_1", 44850.0)) == 1

    plan2 = StopPlan(levels=[StopLevel(qty=10, price=44950.0, type="STOP")])
    engine.update_stop_plan("slot_1", plan2)

    # Move back through the new stop level; it must fire even though idx 0 was
    # previously triggered under the old plan.
    engine.on_price("slot_1", 44960.0)
    actions = engine.on_price("slot_1", 44940.0)
    assert len(actions) == 1
    assert actions[0].price == 44950.0


def test_trailing_stop_activation_threshold_long():
    engine = StopSyncEngine()
    trail = TrailingConfig(distance=100.0, trigger_threshold=45200.0)
    plan = StopPlan(levels=[StopLevel(qty=10, price=44900.0, type="STOP", trailing=trail)])
    engine.register_slot("slot_1", plan, None, 45000.0, Direction.LONG)

    # Below activation threshold: the fixed declared stop remains in force.
    engine.on_price("slot_1", 45100.0)
    actions = engine.on_price("slot_1", 44850.0)
    assert len(actions) == 1
    assert actions[0].price == 44900.0

    # Reset and activate: price crosses the threshold, then the trail ratchets.
    engine2 = StopSyncEngine()
    engine2.register_slot("slot_2", plan, None, 45000.0, Direction.LONG)
    engine2.on_price("slot_2", 45250.0)  # activates; trail = 45150
    engine2.on_price("slot_2", 45300.0)  # trail = 45200
    actions = engine2.on_price("slot_2", 45150.0)  # hits 45200
    assert len(actions) == 1
    assert actions[0].price == 45200.0


def test_short_trailing_stop_ratchets():
    engine = StopSyncEngine()
    trail = TrailingConfig(distance=50.0)
    plan = StopPlan(levels=[StopLevel(qty=10, price=45200.0, type="STOP", trailing=trail)])
    engine.register_slot("slot_1", plan, None, 45000.0, Direction.SHORT)

    # Price falls to 44800 -> trail stop should move to 44850
    engine.on_price("slot_1", 44800.0)
    # Price rises to 44825, still below the trail stop -> no trigger
    actions = engine.on_price("slot_1", 44825.0)
    assert len(actions) == 0
    # Price rises to 44860, above 44850 -> trigger
    actions2 = engine.on_price("slot_1", 44860.0)
    assert len(actions2) == 1
    assert actions2[0].price == 44850.0


def test_stop_action_reduce_only():
    engine = StopSyncEngine()
    stop_plan = StopPlan(levels=[
        StopLevel(qty=5, price=44900.0, type="STOP", reduce_only=True),
        StopLevel(qty=5, price=44800.0, type="STOP", reduce_only=False),
    ])
    target_plan = TargetPlan(levels=[
        TargetLevel(qty=5, price=45100.0, type="LIMIT", reduce_only=False),
    ])
    engine.register_slot("slot_1", stop_plan, target_plan, 45000.0, Direction.LONG)

    actions = engine.on_price("slot_1", 44750.0)
    assert len(actions) == 2
    assert actions[0].reduce_only is True
    assert actions[1].reduce_only is False

    target_actions = engine.on_price("slot_1", 45200.0)
    assert len(target_actions) == 1
    assert target_actions[0].reduce_only is False


def test_on_fill_marks_level_triggered():
    engine = StopSyncEngine()
    plan = StopPlan(levels=[StopLevel(qty=10, price=44900.0, type="STOP")])
    engine.register_slot("slot_1", plan, None, 45000.0, Direction.LONG)

    engine.on_fill("slot_1", 0, "STOP")
    # The level was already marked triggered by on_fill, so price no longer fires.
    actions = engine.on_price("slot_1", 44800.0)
    assert len(actions) == 0


def test_update_stop_plan_unknown_slot_is_no_op():
    engine = StopSyncEngine()
    plan = StopPlan(levels=[StopLevel(qty=10, price=44900.0, type="STOP")])
    engine.update_stop_plan("missing", plan)


def test_register_slot_with_no_plans():
    engine = StopSyncEngine()
    engine.register_slot("slot_1", None, None, 45000.0, Direction.LONG)
    assert engine.on_price("slot_1", 44000.0) == []


def test_indicator_stop_price_none_does_not_trigger():
    """Indicator-driven stops (type='indicator', price=None) are ignored by design."""
    engine = StopSyncEngine()
    plan = StopPlan(levels=[StopLevel(qty=10, price=None, type="indicator")])
    engine.register_slot("slot_1", plan, None, 45000.0, Direction.LONG)

    actions = engine.on_price("slot_1", 44950.0)
    assert actions == []
