"""Test for localtuya."""

from . import *
from custom_components.localtuya import cover as cover_module
from custom_components.localtuya.cover import (
    LocalTuyaCover,
    DOMAIN as PLATFORM_DOMAIN,
    STATE_OPENING,
    STATE_CLOSING,
    STATE_STOPPED,
    STATE_SET_CMD,
    STATE_SET_OPENING,
    STATE_SET_CLOSING,
)

CONFIG = {
    DEVICE_NAME: {
        **DEVICE_CONFIG,
        "entities": [
            {
                "commands_set": "open_close_stop",
                "current_position_dp": "3",
                "entity_category": "None",
                "friendly_name": "Curtain",
                "icon": "",
                "id": "1",
                "platform": "cover",
                "position_inverted": False,
                "positioning_mode": "position",
                "set_position_dp": "2",
                "span_time": 25.0,
            },
        ],
    }
}

DPS_STATUS = {"1": "stop", "2": 80, "3": 80}


async def test_cover():
    device = await init(CONFIG, PLATFORM_DOMAIN, LocalTuyaCover)
    entities: list[LocalTuyaCover] = get_entites(device)

    assert len(entities) > 0
    entity_1, *_ = entities
    entity_1.schedule_update_ha_state = lambda: None
    assert type(entity_1) is LocalTuyaCover

    status = DPS_STATUS.copy()
    device.status_updated(DPS_STATUS)

    assert entity_1.is_closed == False
    assert entity_1.current_cover_position == status["2"]

    await entity_1.async_set_cover_position(position=0)
    assert entity_1._current_state == STATE_SET_CLOSING
    await entity_1.async_set_cover_position(position=100)
    assert entity_1._current_state == STATE_SET_OPENING

    device.status_updated({**status, **{"2": 100, "3": 100}})
    assert entity_1.is_closed == False
    await entity_1.async_set_cover_position(position=100)
    assert entity_1._current_state == STATE_STOPPED

    # Position inverted.
    entity_1._position_inverted = True
    device.status_updated({})
    assert entity_1.is_closed == True

    # await entity_1.async_set_cover_position(position=100)
    # assert entity_1._current_state == STATE_SET_CLOSING


COVER_ENTITY = CONFIG[DEVICE_NAME]["entities"][0]


class Clock:
    """Clock used by the cover module, moved by hand."""

    def __init__(self):
        self.now = 1000.0

    def time(self):
        return self.now

    monotonic = time


@pytest.fixture
def clock(monkeypatch):
    clock = Clock()
    monkeypatch.setattr(cover_module, "time", clock)
    return clock


async def make_cover(raw="stop", position=50, **config):
    """Return a cover, and a function that reports a status from the motor."""
    entities = [{**COVER_ENTITY, **config}]
    device = await init(
        {DEVICE_NAME: {**DEVICE_CONFIG, "entities": entities}},
        PLATFORM_DOMAIN,
        LocalTuyaCover,
    )
    entity, *_ = get_entites(device)
    entity.schedule_update_ha_state = lambda: None

    def report(raw=None, position=None):
        status = {"1": raw, "3": position}
        device.status_updated({k: v for k, v in status.items() if v is not None})

    report(raw, position)
    return entity, report


def shown(entity):
    """Return the state in the same order Home Assistant evaluates it."""
    if entity.is_opening:
        return "opening"
    if entity.is_closing:
        return "closing"
    if (closed := entity.is_closed) is None:
        return None
    return "closed" if closed else "open"


async def test_recorded_close_then_open():
    entity, report = await make_cover("stop", 97)

    await entity.async_close_cover()
    assert (shown(entity), entity.current_cover_position) == ("closing", 97)
    report("close")
    assert shown(entity) == "closing"
    report(position=0)
    assert shown(entity) == "closed"
    report("stop")
    assert shown(entity) == "closed"

    await entity.async_open_cover()
    assert shown(entity) == "opening"
    report("open")
    assert shown(entity) == "opening"
    report("close")
    assert shown(entity) == "opening"
    report(position=99)
    assert shown(entity) == "opening"
    report("stop")
    assert (shown(entity), entity.current_cover_position) == ("open", 99)


async def test_recorded_open_without_travel_limits():
    entity, report = await make_cover("stop", 50)

    await entity.async_open_cover()
    report(position=50)
    assert shown(entity) == "opening"
    report("open")
    assert shown(entity) == "opening"
    report("stop")
    assert (shown(entity), entity.current_cover_position) == ("open", 50)


@pytest.mark.parametrize(
    "command, start, end", [("open", 0, 98), ("open", 0, 99), ("close", 100, 1)]
)
async def test_stops_short_of_the_end(command, start, end):
    entity, report = await make_cover("stop", start)

    await getattr(entity, f"async_{command}_cover")()
    report(command)
    report(position=end)
    assert shown(entity) in ("opening", "closing")
    report("stop")
    assert (shown(entity), entity.current_cover_position) == ("open", end)


async def test_position_2_is_open():
    entity, report = await make_cover("stop", 100)

    await entity.async_close_cover()
    report("close")
    report("stop", 2)
    assert (shown(entity), entity.current_cover_position) == ("open", 2)

    await entity.async_open_cover()
    report("open")
    report("stop", 98)
    await entity.async_set_cover_position(position=2)
    report("close")
    report("stop", 2)
    assert (shown(entity), entity.current_cover_position) == ("open", 2)


async def test_stop_pressed_while_moving():
    entity, report = await make_cover("stop", 0)

    await entity.async_open_cover()
    report("open", 30)
    await entity.async_stop_cover()
    assert shown(entity) == "open"
    report("stop", 40)
    assert (shown(entity), entity.current_cover_position) == ("open", 40)


async def test_stopped_by_remote_while_moving():
    entity, report = await make_cover("stop", 0)

    await entity.async_open_cover()
    report("open", 30)
    report("stop", 40)
    assert (shown(entity), entity.current_cover_position) == ("open", 40)


@pytest.mark.parametrize("pause", [True, False])
async def test_reverse_while_moving(clock, pause):
    entity, report = await make_cover("stop", 0)

    await entity.async_open_cover()
    report("open", 40)
    await entity.async_close_cover()
    if pause:
        clock.now += 0.5
        report("stop")
        clock.now += 0.5
    report("close")
    assert shown(entity) == "closing"
    clock.now += 2
    report(position=1)
    assert shown(entity) == "closing"
    report("stop")
    assert (shown(entity), entity.current_cover_position) == ("open", 1)


async def test_reverse_reported_before_the_command_returns(clock):
    entity, report = await make_cover("stop", 0)
    await entity.async_open_cover()
    report("open", 40)

    async def set_dp(state, dp_id):
        report("stop")

    entity._device.set_dp = set_dp
    await entity.async_close_cover()
    assert shown(entity) == "closing"
    report("close")
    assert shown(entity) == "closing"
    report("stop", 1)
    assert shown(entity) == "open"


async def test_reopened_before_the_last_stop_is_reported(clock):
    entity, report = await make_cover("stop", 50)
    await entity.async_close_cover()
    report("close", 0)
    assert shown(entity) == "closed"

    await entity.async_open_cover()
    report("stop")
    report("open")
    assert shown(entity) == "opening"
    report("stop", 99)
    assert shown(entity) == "open"


async def test_reverse_command_that_only_stops_the_motor(clock):
    entity, report = await make_cover("stop", 0)
    await entity.async_open_cover()
    report("open", 40)
    await entity.async_close_cover()
    report("stop")
    assert shown(entity) == "open"

    # A later move from a remote has no known direction.
    clock.now += 60
    report("open")
    assert shown(entity) == "open"


async def test_move_from_a_remote_does_not_reuse_the_last_direction(clock):
    entity, report = await make_cover("stop", 0)
    await entity.async_open_cover()
    report("open")
    report("stop", 99)
    clock.now += 1
    report("close")
    assert shown(entity) == "open"


async def test_reaches_the_end_without_stop():
    entity, report = await make_cover("open", 100)

    await entity.async_close_cover()
    report("close")
    report(position=60)
    assert shown(entity) == "closing"
    report(position=0)
    assert shown(entity) == "closed"

    await entity.async_open_cover()
    assert shown(entity) == "opening"
    report("open")
    report(position=100)
    assert shown(entity) == "open"


async def test_inverted_position():
    entity, report = await make_cover("stop", 100, position_inverted=True)
    assert shown(entity) == "closed"

    await entity.async_open_cover()
    report("open")
    report("stop", 2)
    assert (shown(entity), entity.current_cover_position) == ("open", 98)

    await entity.async_close_cover()
    report("close")
    report("stop", 98)
    assert (shown(entity), entity.current_cover_position) == ("open", 2)


@pytest.mark.parametrize("still_moving", [True, False])
async def test_reconnects_while_moving(still_moving):
    entity, report = await make_cover("stop", 0)
    await entity.async_open_cover()
    report("open", 30)

    entity._status = {}  # What the entity keeps after a disconnect.
    if still_moving:
        report("open", 60)
        assert shown(entity) == "opening"
    report("stop", 99)
    assert (shown(entity), entity.current_cover_position) == ("open", 99)


@pytest.mark.parametrize(
    "commands_set, opening, stop",
    [
        ("open_close_stop", "OPEN", "STOP"),
        ("open_close_continue", "open", "continue"),
        ("on_off_stop", "on", "stop"),
        ("fz_zz_stop", "fz", "stop"),
        ("zz_fz_stop", "zz", "stop"),
        ("1_2_3", "1", "3"),
        ("0_1_2", "0", "2"),
    ],
)
async def test_stop_of_every_commands_set(commands_set, opening, stop):
    entity, report = await make_cover(stop, 0, commands_set=commands_set)
    await entity.async_open_cover()
    report(opening, 60)
    assert shown(entity) == "opening"
    report(stop, 99)
    assert shown(entity) == "open"


async def test_stop_without_a_position():
    entity, report = await make_cover("stop", 0, positioning_mode="none")
    await entity.async_open_cover()
    report("open")
    assert shown(entity) == "opening"
    report("stop")
    assert shown(entity) is None


async def test_boolean_control_is_unchanged():
    entity, report = await make_cover(False, 0)
    await entity.async_open_cover()
    report(True, 60)
    assert shown(entity) == "opening"
    report(False)
    assert shown(entity) == "opening"
    report(position=100)
    assert shown(entity) == "open"


async def test_timed_cover_is_unchanged(clock):
    entity, report = await make_cover("stop", positioning_mode="timed")
    entity.hass.async_create_task = lambda coro: coro.close() or Mock()
    entity._current_cover_position = 0
    await entity.async_open_cover()
    report("open")
    clock.now += 10
    report("stop")
    assert shown(entity) == "opening"
    await entity.async_stop_cover()
    assert shown(entity) == "open"


@pytest.mark.parametrize("control_changes", [True, False])
async def test_set_position(control_changes):
    entity, report = await make_cover("stop", 100)
    await entity.async_set_cover_position(position=30)
    assert shown(entity) == "closing"
    if control_changes:
        report("close")
    report(position=60)
    assert shown(entity) == "closing"
    report(position=38)
    assert shown(entity) == "closing"
    if control_changes:
        report("stop")
    else:
        report(position=33)
    assert shown(entity) == "open"


@pytest.mark.parametrize("control_changes", [True, False])
async def test_set_position_while_moving(clock, control_changes):
    entity, report = await make_cover("stop", 0)
    await entity.async_open_cover()
    report("open", 80)
    await entity.async_set_cover_position(position=30)
    clock.now += 0.5
    report("stop")  # Answers the stop sent before the new position.
    assert shown(entity) == "closing"
    if control_changes:
        report("close")
    report(position=60)
    assert shown(entity) == "closing"
    if control_changes:
        report("stop")
    else:
        report(position=30)
    assert shown(entity) == "open"
