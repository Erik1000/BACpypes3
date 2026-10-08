"""Local Device address bindings and cache enumeration."""

import asyncio
import importlib.util
from pathlib import Path
import sys
from unittest.mock import AsyncMock

import pytest

from bacpypes3.apdu import (
    IAmRequest,
    ReadAccessSpecification,
    ReadPropertyACK,
    ReadPropertyMultipleACK,
    ReadPropertyMultipleRequest,
    ReadPropertyRequest,
)
from bacpypes3.app import Application, DeviceInfo, DeviceInfoCache
from bacpypes3.basetypes import AddressBinding
from bacpypes3.constructeddata import ListOf
from bacpypes3.errors import PropertyError
from bacpypes3.local.device import DeviceObject
from bacpypes3.primitivedata import ObjectIdentifier
from bacpypes3.pdu import (
    Address,
    IPv4Address,
    IPv6Address,
    LocalBroadcast,
    LocalStation,
    RemoteStation,
    SecureConnectAddress,
)


@pytest.fixture
async def local_device():
    app = Application()
    device = DeviceObject(objectIdentifier=("device", 1), objectName="local-device")
    app.add_object(device)
    try:
        yield app, device
    finally:
        app.close()


async def cache_device(cache, instance, address):
    return await cache.set_device_info(
        IAmRequest(
            iAmDeviceIdentifier=("device", instance),
            maxAPDULengthAccepted=1024,
            segmentationSupported="noSegmentation",
            vendorID=999,
            source=address,
        )
    )


async def test_cache_enumeration():
    cache = DeviceInfoCache()
    assert await cache.get_device_info_all() == []

    first = await cache_device(cache, 100, Address("192.0.2.1"))
    await cache_device(cache, 100, Address("192.0.2.1"))
    assert await cache.get_device_info_all() == [first]

    moved = await cache_device(cache, 100, Address("192.0.2.2"))
    assert await cache.get_device_info_all() == [moved]
    assert await cache.get_device_info(Address("192.0.2.1")) is None

    replacement = await cache_device(cache, 101, Address("192.0.2.2"))
    assert await cache.get_device_info_all() == [replacement]
    assert await cache.get_device_info(100) is None

    records = await cache.get_device_info_all()
    records.clear()
    assert await cache.get_device_info_all() == [replacement]


async def test_unattached_device():
    device = DeviceObject(objectIdentifier=("device", 1), objectName="unattached")
    bindings = await device.read_property("deviceAddressBinding")
    assert isinstance(bindings, ListOf(AddressBinding))
    assert bindings == []


async def test_live_bindings(local_device):
    app, device = local_device
    assert await device.read_property("deviceAddressBinding") == []
    assert "deviceAddressBinding" in [prop.attr for prop in device.propertyList]

    await cache_device(app.device_info_cache, 200, Address("192.0.2.2"))
    await cache_device(app.device_info_cache, 100, Address("192.0.2.1"))
    bindings = await device.read_property(30)
    assert [binding.deviceObjectIdentifier[1] for binding in bindings] == [100, 200]
    assert device.deviceAddressBinding == bindings
    assert ListOf(AddressBinding).decode(bindings.encode()) == bindings

    bindings[0].deviceAddress.macAddress = b"changed"
    bindings.clear()
    current = await device.read_property("deviceAddressBinding")
    assert len(current) == 2
    assert current[0].deviceAddress.macAddress == Address("192.0.2.1").addrAddr

    await cache_device(app.device_info_cache, 100, Address("192.0.2.3"))
    current = await device.read_property("deviceAddressBinding")
    assert len(current) == 2
    assert current[0].deviceAddress.macAddress == Address("192.0.2.3").addrAddr

    await device.write_property("deviceAddressBinding", ListOf(AddressBinding)())
    assert await device.read_property("deviceAddressBinding") == current
    device.deviceAddressBinding = ListOf(AddressBinding)()
    assert device.deviceAddressBinding == current

    app.device_info_cache.instance_cache.clear()
    app.device_info_cache.address_cache.clear()
    empty = await device.read_property("deviceAddressBinding")
    assert empty == []
    assert ListOf(AddressBinding).decode(empty.encode()) == []


@pytest.mark.parametrize(
    "address, network, mac",
    [
        (LocalStation(b"\x05"), 0, b"\x05"),
        (IPv4Address("192.0.2.1:47809"), 0, b"\xc0\x00\x02\x01\xba\xc1"),
        (RemoteStation(42, b"\x05"), 42, b"\x05"),
        (Address("42:5@192.0.2.1"), 42, b"\x05"),
        (
            IPv6Address("[2001:db8::1]:47809"),
            0,
            bytes.fromhex("20010db8000000000000000000000001bac1"),
        ),
        (
            SecureConnectAddress(b"\x02\x11\x22\x33\x44\x55"),
            0,
            b"\x02\x11\x22\x33\x44\x55",
        ),
    ],
)
async def test_address_conversion(local_device, address, network, mac):
    app, device = local_device
    await cache_device(app.device_info_cache, 100, address)
    bindings = await device.read_property("deviceAddressBinding")
    assert len(bindings) == 1
    assert bindings[0].deviceObjectIdentifier == ObjectIdentifier(("device", 100))
    assert bindings[0].deviceAddress.networkNumber == network
    assert bindings[0].deviceAddress.macAddress == mac


async def test_non_station_binding(local_device, caplog):
    app, device = local_device
    app.device_info_cache.instance_cache[100] = DeviceInfo(100, LocalBroadcast())
    assert await device.read_property("deviceAddressBinding") == []
    assert "invalid binding address for device 100" in caplog.text


async def test_binding_list_not_array(local_device):
    _, device = local_device
    with pytest.raises(PropertyError) as error:
        await device.read_property("deviceAddressBinding", index=0)
    assert error.value.errorCode == "propertyIsNotAnArray"


class AsyncDeviceInfoCache(DeviceInfoCache):
    def __init__(self):
        super().__init__()
        self.loop = asyncio.get_running_loop()
        self.records = []
        self.error = None

    async def get_device_info_all(self):
        assert asyncio.get_running_loop() is self.loop
        completed = self.loop.create_future()
        self.loop.call_soon(completed.set_result, None)
        await completed
        if self.error:
            raise self.error
        return list(self.records)


@pytest.mark.parametrize("multiple", [False, True])
@pytest.mark.parametrize("populated", [False, True])
async def test_read_services_custom_cache(local_device, multiple, populated):
    app, device = local_device
    cache = AsyncDeviceInfoCache()
    app.device_info_cache = cache
    if populated:
        cache.records = [
            DeviceInfo(200, RemoteStation(42, b"\x05")),
            DeviceInfo(100, Address("192.0.2.1:47809")),
        ]
    app.response = AsyncMock()
    if multiple:
        request = ReadPropertyMultipleRequest(
            listOfReadAccessSpecs=[
                ReadAccessSpecification(
                    objectIdentifier=device.objectIdentifier,
                    listOfPropertyReferences=[30],
                )
            ],
            source=Address("192.0.2.10"),
        )
        request.apduInvokeID = 1
        await app.do_ReadPropertyMultipleRequest(request)
        response = app.response.call_args.args[0]
        assert isinstance(response, ReadPropertyMultipleACK)
        result = response.listOfReadAccessResults[0].listOfResults[0]
        assert result.propertyIdentifier == 30
        value = result.readResult.propertyValue
    else:
        request = ReadPropertyRequest(
            objectIdentifier=device.objectIdentifier,
            propertyIdentifier=30,
            source=Address("192.0.2.10"),
        )
        request.apduInvokeID = 1
        await app.do_ReadPropertyRequest(request)
        response = app.response.call_args.args[0]
        assert isinstance(response, ReadPropertyACK)
        value = response.propertyValue

    bindings = value.cast_out(ListOf(AddressBinding))
    assert [binding.deviceObjectIdentifier[1] for binding in bindings] == (
        [100, 200] if populated else []
    )
    if populated:
        assert (
            bindings[0].deviceAddress.macAddress == Address("192.0.2.1:47809").addrAddr
        )
        assert bindings[1].deviceAddress.networkNumber == 42
        assert bindings[1].deviceAddress.macAddress == b"\x05"
    assert cache.instance_cache == {}
    assert cache.address_cache == {}

    cache.records = [DeviceInfo(300, LocalStation(b"\x07"))]
    updated = await device.read_property(30)
    assert [binding.deviceObjectIdentifier[1] for binding in updated] == [300]
    snapshots = []
    device._property_monitors["deviceAddressBinding"].append(
        lambda old, new: snapshots.append((old, new))
    )
    await device.write_property(30, ListOf(AddressBinding)())
    assert snapshots == []


@pytest.mark.parametrize("exception_type", [RuntimeError, asyncio.CancelledError])
async def test_custom_cache_failure(local_device, exception_type):
    app, device = local_device
    cache = AsyncDeviceInfoCache()
    cache.error = exception_type("backend unavailable")
    app.device_info_cache = cache
    with pytest.raises(exception_type, match="backend unavailable"):
        await device.read_property("deviceAddressBinding")


@pytest.fixture
def redis_sample(monkeypatch):
    pytest.importorskip("redis")
    sample_path = Path(__file__).parents[2] / "samples" / "custom-device-cache.py"
    spec = importlib.util.spec_from_file_location(
        "custom_device_cache_test", sample_path
    )
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    return module


async def test_redis_enumeration(redis_sample, monkeypatch):
    keys = [f"bacnet:dev:instance:{instance}".encode() for instance in range(105)]

    class FakeRedis:
        def __init__(self):
            self.fetched = []
            self.values = {
                key: f"{instance},192.0.2.1,1024,no-segmentation,999,None".encode()
                for instance, key in enumerate(keys)
            }
            self.values.pop(keys[0])

        async def scan(self, cursor, match, count):
            assert match == "bacnet:dev:instance:*"
            assert count == 100
            if cursor == 0:
                return 1, keys + [keys[1]]
            assert cursor == 1
            return 0, keys[:3]

        async def mget(self, batch):
            assert 0 < len(batch) <= 100
            self.fetched.extend(batch)
            return [self.values.get(key) for key in batch]

    backend = FakeRedis()
    monkeypatch.setattr(redis_sample, "redis", backend, raising=False)
    cache = redis_sample.CustomDeviceInfoCache()
    records = await cache.get_device_info_all()
    assert [record.device_instance for record in records] == list(range(1, 105))
    assert all(record.device_address == Address("192.0.2.1") for record in records)
    assert backend.fetched == keys
    assert cache.instance_cache == {}
    backend.values.clear()
    assert await cache.get_device_info_all() == []


@pytest.mark.parametrize("failure", ["connection", "decode"])
async def test_redis_failure(redis_sample, monkeypatch, failure):
    backend = AsyncMock()
    backend.scan.return_value = (0, [b"bacnet:dev:instance:100"])
    if failure == "connection":
        backend.scan.side_effect = RuntimeError("backend unavailable")
        expected_error = RuntimeError
    else:
        backend.mget.return_value = [b"invalid-record"]
        expected_error = ValueError
    monkeypatch.setattr(redis_sample, "redis", backend, raising=False)
    with pytest.raises(expected_error):
        await redis_sample.CustomDeviceInfoCache().get_device_info_all()
