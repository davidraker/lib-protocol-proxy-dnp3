"""The outstation role: a ServedOutstation on the loopback interface, exercised by the proxy's own master client."""
import asyncio
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest

from protocol_proxy.protocol.dnp3.client import OutstationClient
from protocol_proxy.protocol.dnp3.server import ServedOutstation, ServedPoint
from tests.test_proxy import call, make_proxy

SERVED_POINTS = [
    {'topic': 's/ai0', 'group': 30, 'variation': 6, 'index': 0, 'initial_value': 240.1, 'scaling': 0.1},   # held raw 2401
    {'topic': 's/ai1', 'group': 30, 'variation': 6, 'index': 1},                                           # unset
    {'topic': 's/bi0', 'group': 1, 'variation': 2, 'index': 0, 'initial_value': True, 'event_class': 2},
    {'topic': 's/bo0', 'group': 10, 'variation': 2, 'index': 0, 'initial_value': False},                   # remote-writable by default
    {'topic': 's/bo1', 'group': 10, 'variation': 2, 'index': 1, 'remote_writable': False},
    {'topic': 's/ao0', 'group': 40, 'variation': 1, 'index': 0, 'scaling': 10, 'initial_value': 100},
    {'topic': 's/ctr0', 'group': 20, 'variation': 1, 'index': 0, 'initial_value': 42},
]
MASTER_POINTS = [{k: v for k, v in p.items() if k in ('topic', 'group', 'variation', 'index', 'scaling')} for p in SERVED_POINTS]


class Pushes:
    def __init__(self):
        self.values = []

    async def __call__(self, values):
        self.values.append(values)


@pytest.fixture
async def served():
    pushes = Pushes()
    s = ServedOutstation('127.0.0.1', 0, outstation_address=1, master_address=2, push=pushes)
    s.configure_points(SERVED_POINTS)
    await s.start()
    s.pushes = pushes
    try:
        yield s
    finally:
        await s.close()


@pytest.fixture
async def master(served):
    host, port = served.runner.local_address
    client = OutstationClient(host, port, master_address=2, outstation_address=1, response_timeout=3.0,
                              integrity_poll_interval=0)
    client.configure_points(MASTER_POINTS)
    try:
        yield client
    finally:
        await client.close()


def test_served_point_defaults_and_rejections():
    p = ServedPoint.from_dict({'topic': 't', 'group': 40, 'index': 3, 'scaling': 10})
    assert (p.event_class, p.remote_writable, p.initial_value) == (1, True, None)
    assert ServedPoint.from_dict({'topic': 't', 'group': 30, 'index': 3}).remote_writable is False
    assert ServedPoint.from_dict({'topic': 't', 'group': 30, 'index': 3, 'remote_writable': True}).remote_writable is True
    assert p.raw_typed(250) == 25.0 and ServedPoint.from_dict({'topic': 't', 'group': 20, 'index': 1}).raw_typed('7') == 7
    with pytest.raises(ValueError, match='event class'):
        ServedPoint.from_dict({'topic': 't', 'group': 30, 'index': 3, 'event_class': 5})
    with pytest.raises(ValueError, match='cannot be served'):
        ServedPoint.from_dict({'topic': 't', 'group': 3, 'index': 0})          # double-bit inputs have no database


async def test_served_values_are_seeded_read_and_written(served):
    results, errors = await served.read(['s/ai0', 's/ai1', 's/bi0', 's/ctr0', 's/nope'])
    assert errors == {'s/nope': 'unregistered topic'}
    assert results['s/ai0']['value'] == pytest.approx(240.1) and results['s/ai0']['online'] is True
    assert results['s/ai1']['online'] is False and results['s/ai1']['value'] == 0       # RESTART quality: never set
    assert results['s/bi0']['value'] is True and results['s/ctr0']['value'] == 42
    results, errors = await served.write([{'topic': 's/ai1', 'value': 7.5}, {'topic': 's/bi0', 'value': 'off'},
                                          {'topic': 's/ai0', 'value': 'warm'}, {'topic': 's/zz', 'value': 1}])
    assert results == {'s/ai1': {'status': 'SUCCESS', 'value': 7.5}, 's/bi0': {'status': 'SUCCESS', 'value': 'off'}}
    assert set(errors) == {'s/ai0', 's/zz'} and 'bad value' in errors['s/ai0']
    results, _ = await served.read(['s/ai1', 's/bi0'])
    assert results['s/ai1']['value'] == 7.5 and results['s/ai1']['online'] is True and results['s/bi0']['value'] is False
    assert served.pushes.values == []                                                   # platform writes are not pushed back


async def test_push_all_carries_the_set_values_only(served):
    values = await served.push_all()
    assert values == {'s/ai0': pytest.approx(240.1), 's/bi0': True, 's/bo0': False, 's/ao0': 100.0, 's/ctr0': 42}
    assert served.pushes.values == [values]


async def test_registration_values_seed_new_points_ahead_of_starting_values(served):
    # Points already held keep their values; new points take the caller's value over the row's initial_value.
    assert served.configure_points(SERVED_POINTS + [{'topic': 's/new', 'group': 30, 'index': 9, 'initial_value': 1}],
                                   {'s/ai0': 1.0, 's/new': 5, 's/zz': 3}) == len(SERVED_POINTS) + 1
    assert served.seeded == 1
    results, _ = await served.read(['s/ai0', 's/new'])
    assert results['s/ai0']['value'] == pytest.approx(240.1) and results['s/new']['value'] == 5
    fresh = ServedOutstation('127.0.0.1', 0)
    assert fresh.configure_points(SERVED_POINTS, {'s/ai0': 1.0, 's/ai1': 'x', 's/bi0': 'off'}) == len(SERVED_POINTS)
    assert fresh.seeded == 2                                                             # 'x' is not a number: ignored
    results, _ = await fresh.read(['s/ai0', 's/ai1', 's/bi0', 's/ao0'])
    assert results['s/ai0']['value'] == pytest.approx(1.0) and results['s/bi0']['value'] is False
    assert results['s/ai1']['online'] is False and results['s/ao0']['value'] == 100.0    # no seed: starting value
    assert served.pushes.values == []


async def test_reconfiguration_keeps_values_of_points_that_stay(served):
    await served.write([{'topic': 's/ai1', 'value': 3}])
    count = served.configure_points(SERVED_POINTS[:2] + [{'topic': 's/new', 'group': 30, 'index': 9, 'initial_value': 1}])
    assert count == 3 and set(served.database.analog_inputs) == {0, 1, 9} and not served.database.binary_inputs
    results, _ = await served.read(['s/ai1', 's/new'])
    assert results['s/ai1']['value'] == 3 and results['s/new']['value'] == 1
    with pytest.raises(ValueError, match='both name'):
        served.configure_points([{'topic': 'a', 'group': 30, 'index': 1}, {'topic': 'b', 'group': 30, 'index': 1}])


async def test_a_master_reads_what_the_platform_wrote_and_its_controls_are_pushed(served, master):
    results, errors = await master.read(['s/ai0', 's/bi0', 's/ao0', 's/ctr0', 's/bo0'], mode='integrity')
    assert errors == {}
    assert results['s/ai0']['value'] == pytest.approx(240.1) and results['s/bi0']['value'] is True
    assert results['s/ao0']['value'] == 100.0 and results['s/ctr0']['value'] == 42 and results['s/bo0']['value'] is False

    await served.write([{'topic': 's/ai0', 'value': 230.0}])
    results, _ = await master.read(['s/ai0'], mode='class', classes=[0])
    assert results['s/ai0']['value'] == pytest.approx(230.0)

    results, errors = await master.write([{'topic': 's/bo0', 'value': True}, {'topic': 's/ao0', 'value': 250}])
    assert errors == {} and set(results) == {'s/bo0', 's/ao0'}
    await asyncio.sleep(0.05)
    pushed = {}
    for values in served.pushes.values:
        pushed.update(values)
    assert pushed == {'s/bo0': True, 's/ao0': 250.0}
    results, _ = await served.read(['s/bo0', 's/ao0'])
    assert results['s/bo0']['value'] is True and results['s/ao0']['value'] == 250.0

    results, errors = await master.write([{'topic': 's/bo1', 'value': True}], control_mode='sbo')
    assert results == {} and errors == {'s/bo1': 'status BLOCKED'}                 # not remote-writable
    results, errors = await master.write([{'topic': 's/bo1', 'value': True}])
    assert errors == {'s/bo1': 'status BLOCKED'}


def test_range_refusal_compares_on_the_wire_at_the_limits():
    point = ServedPoint.from_dict({'topic': 't', 'group': 40, 'index': 3, 'scaling': 0.1, 'minimum': 0, 'maximum': 214748364.7})
    assert point.range_refusal(2147483647) is None                      # the 32-bit maximum, 214748364.7 scaled: at the limit
    assert 'above the maximum' in point.range_refusal(2147483648)       # one wire step past it (a 64-bit float write)
    assert point.range_refusal(0) is None and 'below the minimum' in point.range_refusal(-1)
    one_sided = ServedPoint.from_dict({'topic': 't', 'group': 40, 'index': 3, 'minimum': 5})
    assert one_sided.range_refusal(5) is None and one_sided.range_refusal(10 ** 9) is None and one_sided.range_refusal(4) is not None
    assert ServedPoint.from_dict({'topic': 't', 'group': 40, 'index': 3}).range_refusal(10 ** 12) is None      # no range: anything
    with pytest.raises(ValueError, match='above maximum'):
        ServedPoint.from_dict({'topic': 't', 'group': 40, 'index': 3, 'minimum': 5, 'maximum': 1})
    with pytest.raises(ValueError, match='only an analog output'):
        ServedPoint.from_dict({'topic': 't', 'group': 30, 'index': 3, 'maximum': 1})


async def test_a_master_write_outside_the_range_is_refused_and_leaves_the_value_alone():
    points = [{'topic': 's/ao0', 'group': 40, 'variation': 1, 'index': 0, 'scaling': 0.1, 'initial_value': 50.0,
               'minimum': 0, 'maximum': 100}, {'topic': 's/ao1', 'group': 40, 'variation': 1, 'index': 1, 'initial_value': 7}]
    pushes = Pushes()
    s = ServedOutstation('127.0.0.1', 0, outstation_address=1, master_address=2, push=pushes)
    s.configure_points(points)
    await s.start()
    host, port = s.runner.local_address
    client = OutstationClient(host, port, master_address=2, outstation_address=1, response_timeout=3.0, integrity_poll_interval=0)
    client.configure_points([{k: v for k, v in p.items() if k in ('topic', 'group', 'variation', 'index', 'scaling')} for p in points])
    try:
        for mode in ('direct', 'sbo'):
            for value in (-0.2, 101, 5000):
                results, errors = await client.write([{'topic': 's/ao0', 'value': value}], control_mode=mode)
                assert (results, errors) == ({}, {'s/ao0': 'status OUT_OF_RANGE'}), (mode, value)
        results, _ = await s.read(['s/ao0'])
        assert results['s/ao0']['value'] == 50.0 and pushes.values == []          # refused: not stored, not pushed
        for value in (0, 100, 63.5):
            results, errors = await client.write([{'topic': 's/ao0', 'value': value}])
            assert errors == {} and set(results) == {'s/ao0'}, value
        results, errors = await client.write([{'topic': 's/ao1', 'value': 1e9}])     # no range on this point
        assert errors == {}
        results, _ = await s.read(['s/ao0', 's/ao1'])
        assert results['s/ao0']['value'] == pytest.approx(63.5) and results['s/ao1']['value'] == 1e9
    finally:
        await client.close()
        await s.close()


async def test_analog_output_status_is_32_bit_by_default_and_16_bit_on_request():
    """A Class 0 poll answers g40 in the configured variation: 32-bit unless a 16-bit one is asked for."""
    big = [{'topic': 's/ao0', 'group': 40, 'variation': 1, 'index': 0, 'initial_value': 100000}]
    seen = {}
    for name, kwargs in (('default', {}), ('16-bit', {'analog_output_variation': 2})):
        s = ServedOutstation('127.0.0.1', 0, outstation_address=1, master_address=2, **kwargs)
        s.configure_points(big)
        await s.start()
        host, port = s.runner.local_address
        client = OutstationClient(host, port, master_address=2, outstation_address=1, response_timeout=3.0,
                                  integrity_poll_interval=0)
        client.configure_points([big[0] | {'scaling': 1}])
        try:
            results, errors = await client.read(['s/ao0'], mode='class', classes=[0])
            assert errors == {}
            seen[name] = results['s/ao0']['value']
        finally:
            await client.close()
            await s.close()
    assert seen == {'default': 100000.0, '16-bit': 32767.0}      # the 16-bit status clamps to its limit (OVER_RANGE)


async def test_analog_output_status_can_be_kept_out_of_class_0():
    """With analog_output_in_class_0 off a Class 0 poll leaves analog outputs out; reading them by index still works."""
    points = [{'topic': 's/ai0', 'group': 30, 'variation': 6, 'index': 0, 'initial_value': 5},
              {'topic': 's/ao0', 'group': 40, 'variation': 1, 'index': 0, 'initial_value': 7}]
    s = ServedOutstation('127.0.0.1', 0, outstation_address=1, master_address=2, analog_output_in_class_0=False)
    s.configure_points(points)
    await s.start()
    host, port = s.runner.local_address
    client = OutstationClient(host, port, master_address=2, outstation_address=1, response_timeout=3.0,
                              integrity_poll_interval=0)
    client.configure_points(points)
    try:
        results, _ = await client.read(['s/ai0', 's/ao0'], mode='class', classes=[0])
        assert results['s/ai0']['value'] == 5.0 and 's/ao0' not in results
        results, errors = await client.read(['s/ao0'], mode='points')
        assert errors == {} and results['s/ao0']['value'] == 7.0
    finally:
        await client.close()
        await s.close()


def test_the_served_outstation_config_carries_the_variation():
    assert ServedOutstation('127.0.0.1', 0).outstation.config.analog_output_static_variation == 1
    assert ServedOutstation('127.0.0.1', 0, analog_output_variation=2).outstation.config.analog_output_static_variation == 2
    assert ServedOutstation('127.0.0.1', 0).outstation.config.analog_output_in_class_0 is True
    assert ServedOutstation('127.0.0.1', 0, analog_output_in_class_0=False).outstation.config.analog_output_in_class_0 is False


async def test_proxy_registers_serves_and_closes_an_outstation():
    proxy = make_proxy()
    pushes = []

    async def fake_push(client, values):
        pushes.append((client.remote_id, values))
    proxy._push = fake_push
    remote = uuid4()
    reply = await call(proxy, proxy.register_outstation_endpoint,
                       {'role': 'outstation', 'host': '127.0.0.1', 'port': 0, 'outstation_address': 4, 'master_address': 3,
                        'points': SERVED_POINTS, 'values': {'s/ai1': 11, 's/ai0': 0}}, remote=remote)
    key = 'outstation:127.0.0.1:0:4'
    assert reply == {'result': {'server': key, 'points': len(SERVED_POINTS), 'role': 'outstation', 'seeded': 2}, 'error': {}}
    served = proxy.servers[key]
    assert proxy.remotes[remote] is served and served.runner.is_running
    await asyncio.sleep(0.05)
    assert pushes and pushes[0][0] == remote and pushes[0][1]['s/ctr0'] == 42       # the table, pushed on registration
    assert pushes[0][1]['s/ai1'] == 11 and pushes[0][1]['s/ai0'] == 0      # the caller's values beat the starting values

    reply = await call(proxy, proxy.read_points_endpoint, {'mode': 'class', 'topics': ['s/ai0']}, remote=remote)
    assert reply['result']['s/ai0']['value'] == 0 and reply['result']['s/ai0']['online'] is True
    reply = await call(proxy, proxy.write_points_endpoint, {'operations': [{'topic': 's/ai0', 'value': 1.5}]}, remote=remote)
    assert reply == {'result': {'s/ai0': {'status': 'SUCCESS', 'value': 1.5}}, 'error': {}}

    # Re-registering with the same listener keeps the served outstation; a changed table replaces the points.
    reply = await call(proxy, proxy.register_outstation_endpoint,
                       {'role': 'server', 'host': '127.0.0.1', 'port': 0, 'outstation_address': 4, 'points': SERVED_POINTS[:1]},
                       remote=remote)
    assert reply['result']['points'] == 1 and proxy.servers[key] is served

    reply = await call(proxy, proxy.register_outstation_endpoint, {'role': 'sideways', 'points': []}, remote=remote)
    assert 'Unknown role' in reply['error']['outstation']
    reply = await call(proxy, proxy.register_outstation_endpoint, {'role': 'outstation', 'port': 0, 'points': [
        {'topic': 'x', 'group': 3, 'index': 0}]}, remote=uuid4())
    assert 'cannot be served' in reply['error']['outstation'] and len(proxy.servers) == 1

    reply = await call(proxy, proxy.close_outstation_endpoint, {}, remote=remote)
    assert reply['result'] == {'closed': True} and proxy.servers == {} and proxy.remotes == {}
    assert not served.runner.is_running


async def test_registering_a_second_outstation_on_a_busy_port_is_an_error():
    proxy = make_proxy()
    proxy._push = lambda client, values: asyncio.sleep(0)
    first = await call(proxy, proxy.register_outstation_endpoint,
                       {'role': 'outstation', 'host': '127.0.0.1', 'port': 0, 'outstation_address': 1, 'points': []})
    port = proxy.servers[first['result']['server']].runner.local_address[1]
    try:
        reply = await call(proxy, proxy.register_outstation_endpoint,
                           {'role': 'outstation', 'host': '127.0.0.1', 'port': port, 'outstation_address': 2, 'points': []},
                           remote=uuid4())
        assert reply['result'] == {} and reply['error']['outstation'] and len(proxy.servers) == 1
    finally:
        for served in list(proxy.servers.values()):
            await served.close()
