import pytest
from execution_kernel.lifecycle.stop_sync import StopSyncEngine, StopAction
from execution_kernel.types import StopPlan, StopLevel, TargetPlan, TargetLevel, Direction, TrailingConfig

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
