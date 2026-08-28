#!/usr/bin/env python3
import argparse
import datetime
import logging

from pymodbus.client import ModbusTcpClient
from pymodbus.client.mixin import ModbusClientMixin
import asyncio
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
from prometheus_client import Gauge
from prometheus_client import start_http_server
from prometheus_client import Counter, Histogram

datapoint = {
    'measurement': 'SolarEdge',
    'tags': {},
    'fields': {}
}
reg_block = {}
promInv = {}
promMeter = {}
logger = logging.getLogger('solaredge')

# Prometheus counters/histogram for Modbus I/O health
modbus_send_errors = Counter('modbus_send_errors_total', 'Modbus send() failures', ['section'])
modbus_recv_errors = Counter('modbus_recv_errors_total', 'Modbus recv() failures', ['section'])
modbus_timeouts    = Counter('modbus_timeouts_total', 'Modbus timeouts', ['section'])
modbus_req_latency_sec = Histogram('modbus_request_latency_seconds', 'ReadHoldingRegisters latency', ['section'])

############################################################

def battery_string_for_log(value):
    """Format a Modbus string for startup logs; unprintable bytes as \\xNN."""
    out = []
    for ch in value:
        if ch.isprintable():
            out.append(ch)
        else:
            out.append('\\x%02x' % ord(ch))
    return ''.join(out)

def publish_metrics(dictobj, objtype, metriclabel, meternum=0, legacysupport=False):

    global datapoint

    if objtype == 'inverter' or objtype == 'battery':
        global promInv
        for key, value in dictobj.items():
            # InfluxDB metrics
            datapoint['fields'][key] = value
            # Prometheus Metrics
            if key in promInv:
                promInv[key].set(value)
            else:
                promInv[key] = Gauge(key, key)
                promInv[key].set(value)

    if objtype == 'meter':
        global promMeter
        for key, value in dictobj.items():
            # InfluxDB Metrics
            datapoint['fields'][key] = value
            # Prometheus Metrics
            if meternum==1 and legacysupport==True:
                if key in promMeter:
                    promMeter[key].set(value)
                else:
                    promMeter[key] = Gauge(key, key + ' - ' + metriclabel)
                    promMeter[key].set(value)
            else:
                metricname = key.replace('M_', 'M' + str(meternum) + '_')
                if metricname in promMeter:
                    promMeter[metricname].set(value)
                else:
                    promMeter[metricname] = Gauge(metricname, metricname + ' - ' + metriclabel)
                    promMeter[metricname].set(value)
                  
############################################################


async def write_to_influx(dbhost, dbport, mbmeters, mbbatteries, period, dbname, legacysupport, uname, passw, once=False):
    global client
    global datapoint
    global reg_block
    global promInv
    global promMeter

    def trunc_float(floatval):
        return float('%.2f' % floatval)

    try:
        url = f"http://{dbhost}:{dbport}"
        solar_client = InfluxDBClient(url=url, org="-", token=f"{uname}:{passw}")
        write_api = solar_client.write_api(write_options=SYNCHRONOUS)
        bucket = dbname

        def write_point(datapoint):
            p = Point(datapoint["measurement"])
            for k, v in datapoint.get("fields", {}).items():
                p = p.field(k, v)
            for k, v in datapoint.get("tags", {}).items():
                p = p.tag(k, v)
            if "time" in datapoint:
                p = p.time(datapoint["time"])
            write_api.write(bucket=bucket, record=p)
    except Exception as e:
        logger.error(f'Error during connection to InfluxDb {dbhost}: {e}')
        return
    logger.info('Database opened and initialized')

    # Single persistent Modbus client reused across all read_regs calls
    modbus_client = ModbusTcpClient(args.inverter_ip, port=args.inverter_port, timeout=10.0)
    _connect_failures = 0

    async def ensure_connected():
        nonlocal _connect_failures
        if modbus_client.is_socket_open():
            return True
        if _connect_failures > 0:
            backoff = min(5 * (2 ** (_connect_failures - 1)), 60)
            logger.warning(f'Inverter connection failed {_connect_failures} time(s); waiting {backoff}s before reconnecting...')
            await asyncio.sleep(backoff)
        if modbus_client.connect():
            if _connect_failures > 0:
                logger.info('Reconnected to inverter.')
            _connect_failures = 0
            return True
        _connect_failures += 1
        logger.error(f'Failed to connect to inverter (attempt {_connect_failures})')
        return False

    async def read_regs(addr: int, count: int, section: str):
        """Read holding registers with reconnect and error handling."""
        nonlocal _connect_failures
        if not await ensure_connected():
            return None
        try:
            # Measure request latency for this section
            with modbus_req_latency_sec.labels(section=section).time():
                rb = modbus_client.read_holding_registers(addr, count=count, device_id=args.unitid)

            if rb.isError():
                logger.error(f'Modbus error in section {section}: {rb}')
                modbus_send_errors.labels(section=section).inc()
                modbus_client.close()
                _connect_failures += 1
                return None

            _connect_failures = 0
            return rb.registers

        except Exception as e:
            logger.error(f'Modbus I/O exception in section {section}: {e}')
            modbus_recv_errors.labels(section=section).inc()
            try:
                modbus_client.close()
            except Exception:
                pass
            _connect_failures += 1
            return None

    # Read the common blocks on the Inverter
    while True:
        reg_block = {}
        reg_block = await read_regs(40004, 65, "inv_info")
        if reg_block:
            InvManufacturer = ModbusClientMixin.convert_from_registers(reg_block[0:16], ModbusClientMixin.DATATYPE.STRING, word_order="big")
            InvModel = ModbusClientMixin.convert_from_registers(reg_block[16:32], ModbusClientMixin.DATATYPE.STRING, word_order="big")
            Invfoo = ModbusClientMixin.convert_from_registers(reg_block[32:40], ModbusClientMixin.DATATYPE.STRING, word_order="big")
            InvVersion = ModbusClientMixin.convert_from_registers(reg_block[40:48], ModbusClientMixin.DATATYPE.STRING, word_order="big")
            InvSerialNumber = ModbusClientMixin.convert_from_registers(reg_block[48:64], ModbusClientMixin.DATATYPE.STRING, word_order="big")
            InvDeviceAddress = ModbusClientMixin.convert_from_registers([reg_block[64]], ModbusClientMixin.DATATYPE.UINT16, word_order="big")

            print('*' * 60)
            print('* Inverter Info')
            print('*' * 60)
            print(' Manufacturer: ' + InvManufacturer)
            print(' Model: ' + InvModel)
            print(' Version: ' + InvVersion)
            print(' Serial Number: ' + InvSerialNumber)
            print(' ModBus ID: ' + str(InvDeviceAddress))
            break
        else:
            continue

    # Read the common blocks on the meter/s (if present)
    connflag = False
    if mbmeters >= 1:
        while True:
            dictMeterLabel = []
            for x in range(1, mbmeters+1):
                reg_block = {}
                if x==1:
                    reg_block = await read_regs(40123, 65, f"meter_info_{x}")
                if x==2:
                    reg_block = await read_regs(40297, 65, f"meter_info_{x}")
                if x==3:
                    reg_block = await read_regs(40471, 65, f"meter_info_{x}")
                if reg_block:
                    logger.debug(f'meter_info_{x} raw reg_block: {reg_block}')
                    MManufacturer = ModbusClientMixin.convert_from_registers(reg_block[0:16], ModbusClientMixin.DATATYPE.STRING, word_order="big")
                    MModel = ModbusClientMixin.convert_from_registers(reg_block[16:32], ModbusClientMixin.DATATYPE.STRING, word_order="big")
                    MOption = ModbusClientMixin.convert_from_registers(reg_block[32:40], ModbusClientMixin.DATATYPE.STRING, word_order="big")
                    MVersion = ModbusClientMixin.convert_from_registers(reg_block[40:48], ModbusClientMixin.DATATYPE.STRING, word_order="big")
                    MSerialNumber = ModbusClientMixin.convert_from_registers(reg_block[48:64], ModbusClientMixin.DATATYPE.STRING, word_order="big")
                    MDeviceAddress = ModbusClientMixin.convert_from_registers([reg_block[64]], ModbusClientMixin.DATATYPE.UINT16, word_order="big")
                    fooLabel = MManufacturer.split('\x00')[0] + '(' + MSerialNumber.split('\x00')[0] + ')'
                    dictMeterLabel.append(fooLabel)
                    print('*' * 60)
                    print('* Meter ' + str(x) + ' Info')
                    print('*' * 60)
                    print(' Manufacturer: ' + MManufacturer)
                    print(' Model: ' + MModel)
                    print(' Mode: ' + MOption)
                    print(' Version: ' + MVersion)
                    print(' Serial Number: ' + MSerialNumber)
                    print(' ModBus ID: ' + str(MDeviceAddress))
                    if x==mbmeters:
                        print('*' * 60)
                    connflag = True
                else:
                    continue
            if connflag:
                break

    # Read the common blocks on the battery/s (if present)
    battflag = False
    if mbbatteries >= 1:
        while True:
            dictBattery = []
            for x in range(1, mbbatteries+1):
                reg_block = {}
                if x==1:
                    reg_block = await read_regs(57600, 76, f"battery_info_{x}")
                if x==2:
                    reg_block = await read_regs(57856, 76, f"battery_info_{x}")
                if x==3:
                    reg_block = await read_regs(58368, 76, f"battery_info_{x}")
                if reg_block:
                    logger.debug(f'battery_info_{x} raw reg_block: {reg_block}')
                    BManufacturer = ModbusClientMixin.convert_from_registers(reg_block[0:16], ModbusClientMixin.DATATYPE.STRING, word_order="big")
                    BModel = ModbusClientMixin.convert_from_registers(reg_block[16:32], ModbusClientMixin.DATATYPE.STRING, word_order="big")
                    BVersion = ModbusClientMixin.convert_from_registers(reg_block[32:48], ModbusClientMixin.DATATYPE.STRING, word_order="big")
                    BSerialNumber = ModbusClientMixin.convert_from_registers(reg_block[48:64], ModbusClientMixin.DATATYPE.STRING, word_order="big")
                    BDeviceAddress = ModbusClientMixin.convert_from_registers([reg_block[64]], ModbusClientMixin.DATATYPE.UINT16, word_order="big")
                    BSunSpecDID = ModbusClientMixin.convert_from_registers([reg_block[65]], ModbusClientMixin.DATATYPE.UINT16, word_order="big")
                    BRatedEnergy = ModbusClientMixin.convert_from_registers(reg_block[66:68], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    BMaxChargePower = ModbusClientMixin.convert_from_registers(reg_block[68:70], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    BMaxDischargePower = ModbusClientMixin.convert_from_registers(reg_block[70:72], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    BMaxChargePeakPower = ModbusClientMixin.convert_from_registers(reg_block[72:74], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    BMaxDischargePeakPower = ModbusClientMixin.convert_from_registers(reg_block[74:76], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooLabel = BManufacturer.split('\x00')[0] + '(' + BSerialNumber.split('\x00')[0] + ')'
                    dictBattery.append(fooLabel)
                    print('*' * 60)
                    print('* Battery ' + str(x) + ' Info')
                    print('*' * 60)
                    print(' Manufacturer: ' + battery_string_for_log(BManufacturer))
                    print(' Model: ' + battery_string_for_log(BModel))
                    print(' Version: ' + battery_string_for_log(BVersion))
                    print(' Serial Number: ' + battery_string_for_log(BSerialNumber))
                    print(' ModBus ID: ' + str(BDeviceAddress))
                    print(' SunSpec DID: ' + str(BSunSpecDID))
                    print(' Rated Energy: ' + str(BRatedEnergy))
                    print(' Max Charge Power: ' + str(BMaxChargePower))
                    print(' Max Discharge Power: ' + str(BMaxDischargePower))
                    print(' Max Charge Peak Power: ' + str(BMaxChargePeakPower))
                    print(' Max Discharge Peak Power: ' + str(BMaxDischargePeakPower))
                    if x==mbbatteries:
                        print('*' * 60)
                    battflag = True
                else:
                    continue
            if battflag:
                break

    # Start the loop for collecting the metrics...
    while True:
        try:
            reg_block = {}
            dictInv = {}
            reg_block = await read_regs(40069, 50, "inverter")
            if reg_block:
                # print(reg_block)
                # reg_block[0] = Sun Spec DID
                # reg_block[1] = Length of Model Block
                # reg_block[2] = AC Total current value
                # reg_block[3] = AC Phase A current value
                # reg_block[4] = AC Phase B current value
                # reg_block[5] = AC Phase C current value
                # reg_block[6] = AC current scale factor
                # reg_block[7] = AC Phase A to B voltage value
                # reg_block[8] = AC Phase B to C voltage value
                # reg_block[9] = AC Phase C to A voltage value
                # reg_block[10] = AC Phase A to N voltage value
                # reg_block[11] = AC Phase B to N voltage value
                # reg_block[12] = AC Phase C to N voltage value
                # reg_block[13] = AC voltage scale factor
                # reg_block[14] = AC Power value
                # reg_block[15] = AC Power scale factor
                # reg_block[16] = AC Frequency value
                # reg_block[17] = AC Frequency scale factor
                # reg_block[18] = AC Apparent Power
                # reg_block[19] = AC Apparent Power scale factor
                # reg_block[20] = AC Reactive Power
                # reg_block[21] = AC Reactive Power scale factor
                # reg_block[22] = AC Power Factor
                # reg_block[23] = AC Power Factor scale factor
                # reg_block[24] = AC Lifetime Energy (HI bits)
                # reg_block[25] = AC Lifetime Energy (LO bits)
                # reg_block[26] = AC Lifetime Energy scale factor
                # reg_block[27] = DC Current value
                # reg_block[28] = DC Current scale factor
                # reg_block[29] = DC Voltage value
                # reg_block[30] = DC Voltage scale factor
                # reg_block[31] = DC Power value
                # reg_block[32] = DC Power scale factor
                # reg_block[34] = Inverter temp
                # reg_block[37] = Inverter temp scale factor
                # reg_block[38] = Inverter Operating State
                # reg_block[39] = Inverter Status Code
                datapoint = {
                    'measurement': 'Inverter',
                    'fields': {}
                }
                logger.debug(f'inverter reg_block: {str(reg_block)}')

                # SunSpec DID
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[0]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'SunSpec_DID'
                dictInv[fooName] = fooVal if fooVal < 65535 else 0.0
                # SunSpec Length
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[1]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'SunSpec_Length'
                dictInv[fooName] = fooVal if fooVal < 65535 else 0.0
                # AC Current scale factor
                ac_current_sf = ModbusClientMixin.convert_from_registers([reg_block[6]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                ac_current_sf = 10 ** ac_current_sf
                # AC Current
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[2]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'AC_Current'
                dictInv[fooName] = fooVal * ac_current_sf if fooVal < 65535 else 0.0
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[3]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'AC_CurrentA'
                dictInv[fooName] = fooVal * ac_current_sf if fooVal < 65535 else 0.0
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[4]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'AC_CurrentB'
                dictInv[fooName] = fooVal * ac_current_sf if fooVal < 65535 else 0.0
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[5]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'AC_CurrentC'
                dictInv[fooName] = fooVal * ac_current_sf if fooVal < 65535 else 0.0
                # AC Voltage scale factor
                ac_voltage_sf = ModbusClientMixin.convert_from_registers([reg_block[13]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                ac_voltage_sf = 10 ** ac_voltage_sf
                # AC Voltage
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[7]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'AC_VoltageAB'
                dictInv[fooName] = fooVal * ac_voltage_sf if fooVal < 65535 else 0.0
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[8]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'AC_VoltageBC'
                dictInv[fooName] = fooVal * ac_voltage_sf if fooVal < 65535 else 0.0
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[9]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'AC_VoltageCA'
                dictInv[fooName] = fooVal * ac_voltage_sf if fooVal < 65535 else 0.0
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[10]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'AC_VoltageAN'
                dictInv[fooName] = fooVal * ac_voltage_sf if fooVal < 65535 else 0.0
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[11]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'AC_VoltageBN'
                dictInv[fooName] = fooVal * ac_voltage_sf if fooVal < 65535 else 0.0
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[12]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'AC_VoltageCN'
                dictInv[fooName] = fooVal * ac_voltage_sf if fooVal < 65535 else 0.0
                # AC Power scale factor
                ac_power_sf = ModbusClientMixin.convert_from_registers([reg_block[15]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                ac_power_sf = 10 ** ac_power_sf
                # AC Power
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[14]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                fooName = 'AC_Power'
                dictInv[fooName] = fooVal * ac_power_sf if fooVal < 65535 else 0.0
                # AC Frequency scale factor
                ac_freq_sf = ModbusClientMixin.convert_from_registers([reg_block[17]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                ac_freq_sf = 10 ** ac_freq_sf
                # AC Frequency
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[16]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'AC_Frequency'
                dictInv[fooName] = fooVal * ac_freq_sf if fooVal < 65535 else 0.0
                # AC Apparent Power scale factor
                ac_va_sf = ModbusClientMixin.convert_from_registers([reg_block[19]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                ac_va_sf = 10 ** ac_va_sf
                # AC Apparent Power
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[18]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                fooName = 'AC_VA'
                dictInv[fooName] = fooVal * ac_va_sf if fooVal < 65535 else 0.0
                # AC Reactive Power scale factor
                ac_var_sf = ModbusClientMixin.convert_from_registers([reg_block[21]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                ac_var_sf = 10 ** ac_var_sf
                # AC Reactive Power
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[20]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                fooName = 'AC_VAR'
                dictInv[fooName] = fooVal * ac_var_sf if fooVal < 65535 else 0.0
                # AC Power Factor scale factor
                ac_pf_sf = ModbusClientMixin.convert_from_registers([reg_block[23]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                ac_pf_sf = 10 ** ac_pf_sf
                # AC Power Factor
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[22]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                fooName = 'AC_PF'
                dictInv[fooName] = fooVal * ac_pf_sf if fooVal < 65535 else 0.0
                # AC Lifetime Energy scale factor
                ac_wh_sf = ModbusClientMixin.convert_from_registers([reg_block[26]], ModbusClientMixin.DATATYPE.UINT16, word_order="big")
                ac_wh_sf = 10 ** ac_wh_sf
                # AC Lifetime Energy Production
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers(reg_block[24:26], ModbusClientMixin.DATATYPE.UINT32, word_order="big"))
                fooName = 'AC_Energy_WH'
                dictInv[fooName] = fooVal * ac_wh_sf if fooVal < 4294967295 else 0.0
                # DC Current scale factor
                dc_current_sf = ModbusClientMixin.convert_from_registers([reg_block[28]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                dc_current_sf = 10 ** dc_current_sf
                # DC Current
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[27]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'DC_Current'
                dictInv[fooName] = fooVal * dc_current_sf if fooVal < 65535 else 0.0
                # DC Voltage scale factor
                dc_voltage_sf = ModbusClientMixin.convert_from_registers([reg_block[30]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                dc_voltage_sf = 10 ** dc_voltage_sf
                # DC Voltage
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[29]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'DC_Voltage'
                dictInv[fooName] = fooVal * dc_voltage_sf if fooVal < 65535 else 0.0
                # DC Power scale factor
                dc_power_sf = ModbusClientMixin.convert_from_registers([reg_block[32]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                dc_power_sf = 10 ** dc_power_sf
                # DC Power
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[31]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                fooName = 'DC_Power'
                dictInv[fooName] = fooVal * dc_power_sf if fooVal < 65535 else 0.0
                # Inverter temp scale factor
                temp_sf = ModbusClientMixin.convert_from_registers([reg_block[37]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                temp_sf = 10 ** temp_sf
                # Inverter temp
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[34]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                fooName = 'Temp_Sink'
                dictInv[fooName] = fooVal * temp_sf if fooVal < 65535 else 0.0
                # Inverter Operating State
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[38]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'Status'
                dictInv[fooName] = fooVal if fooVal < 65535 else 0.0
                # Inverter Status Code
                fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[39]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                fooName = 'Status_Vendor'
                dictInv[fooName] = fooVal if fooVal < 65535 else 0.0
                # Adding the ScaleFactor elements
                dictInv['AC_Current_SF'] = 0.0
                dictInv['AC_Voltage_SF'] = 0.0
                dictInv['AC_Power_SF'] = 0.0
                dictInv['AC_Frequency_SF'] = 0.0
                dictInv['AC_VA_SF'] = 0.0
                dictInv['AC_VAR_SF'] = 0.0
                dictInv['AC_PF_SF'] = 0.0
                dictInv['AC_Energy_WH_SF'] = 0.0
                dictInv['DC_Current_SF'] = 0.0
                dictInv['DC_Voltage_SF'] = 0.0
                dictInv['DC_Power_SF'] = 0.0
                dictInv['Temp_SF'] = 0.0
                logger.debug(f'Inverter')
                for j, k in dictInv.items():
                    logger.debug(f'  {j}: {k}')
                publish_metrics(dictInv, 'inverter', '')
                logger.debug('Done publishing inverter metrics...')
                datapoint['time'] = str(datetime.datetime.now(datetime.UTC).isoformat())
                logger.debug(f'Writing to Influx: {str(datapoint)}')
                try:
                    write_point(datapoint)
                    logger.info('Wrote Inverter datapoint to Influx.')
                except Exception as e:
                    logger.error(f'Failed to write inverter data to InfluxDB: {e}')

            else:
                continue
                    
            for x in range(1, mbmeters+1):
                # Now loop through this for each meter that is attached.
                logger.debug(f'Meter={str(x)}')
                reg_block = {}
                dictM = {}

                # Start point is different for each meter
                if x==1:
                    reg_block = await read_regs(40188, 105, f"meter{x}")
                if x==2:
                    reg_block = await read_regs(40362, 105, f"meter{x}")
                if x==3:
                    reg_block = await read_regs(40537, 105, f"meter{x}")
                # Guard for meter labels
                if not dictMeterLabel or len(dictMeterLabel) < x:
                    logger.error(f'Meter labels not initialized for meter {x}; skipping this read.')
                    continue
                if reg_block:
                    logger.debug(f'meter reg_block: {str(reg_block)}')
                
                    # Set the Label to use for the Meter Metrics for Prometheus
                    metriclabel = dictMeterLabel[x-1]
                    # Clear data from inverter, otherwise we publish that again!
                    datapoint = {
                        'measurement': dictMeterLabel[x-1],
                        'fields': {}
                    }
                    
                    # SunSpec DID
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[0]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                    fooName = 'M_SunSpec_DID'
                    if fooVal >= 65535:
                        logger.warning(f'Meter {x} SunSpec DID read back as 0xFFFF ("not implemented") — the inverter is not currently reporting live data for this meter over Modbus, even though its identification block was found. Check the meter configuration in SetApp (Site Communication > Modbus/Meter).')
                    dictM[fooName] = fooVal if fooVal < 65535 else 0.0
                    # SunSpec Length
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[1]], ModbusClientMixin.DATATYPE.UINT16, word_order="big"))
                    fooName = 'M_SunSpec_Length'
                    dictM[fooName] = fooVal if fooVal < 65535 else 0.0
                    # AC Current scale factor
                    m_ac_current_sf = ModbusClientMixin.convert_from_registers([reg_block[6]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                    m_ac_current_sf = 10 ** m_ac_current_sf
                    # AC Current
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[2]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_Current'
                    dictM[fooName] = fooVal * m_ac_current_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[3]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_CurrentA'
                    dictM[fooName] = fooVal * m_ac_current_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[4]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_CurrentB'
                    dictM[fooName] = fooVal * m_ac_current_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[5]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_CurrentC'
                    dictM[fooName] = fooVal * m_ac_current_sf if fooVal < 32768 else 0.0
                    # AC Voltage scale factor
                    m_ac_voltage_sf = ModbusClientMixin.convert_from_registers([reg_block[15]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                    m_ac_voltage_sf = 10 ** m_ac_voltage_sf
                    # AC Voltage
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[7]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VoltageLN'
                    dictM[fooName] = fooVal * m_ac_voltage_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[8]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VoltageAN'
                    dictM[fooName] = fooVal * m_ac_voltage_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[9]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VoltageBN'
                    dictM[fooName] = fooVal * m_ac_voltage_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[10]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VoltageCN'
                    dictM[fooName] = fooVal * m_ac_voltage_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[11]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VoltageLL'
                    dictM[fooName] = fooVal * m_ac_voltage_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[12]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VoltageAB'
                    dictM[fooName] = fooVal * m_ac_voltage_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[13]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VoltageBC'
                    dictM[fooName] = fooVal * m_ac_voltage_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[14]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VoltageCA'
                    dictM[fooName] = fooVal * m_ac_voltage_sf if fooVal < 32768 else 0.0
                    # AC Frequency scale factor
                    m_ac_freq_sf = ModbusClientMixin.convert_from_registers([reg_block[17]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                    m_ac_freq_sf = 10 ** m_ac_freq_sf
                    # AC Frequency
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[16]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_Frequency'
                    dictM[fooName] = fooVal * m_ac_freq_sf if fooVal < 32768 else 0.0
                    # AC Real Power scale factor
                    m_ac_power_sf = ModbusClientMixin.convert_from_registers([reg_block[22]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                    m_ac_power_sf = 10 ** m_ac_power_sf
                    # AC Real Power
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[18]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_Power'
                    dictM[fooName] = fooVal * m_ac_power_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[19]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_Power_A'
                    dictM[fooName] = fooVal * m_ac_power_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[20]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_Power_B'
                    dictM[fooName] = fooVal * m_ac_power_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[21]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_Power_C'
                    dictM[fooName] = fooVal * m_ac_power_sf if fooVal < 32768 else 0.0
                    # AC Apparent Power scale factor
                    m_ac_va_sf = ModbusClientMixin.convert_from_registers([reg_block[27]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                    m_ac_va_sf = 10 ** m_ac_va_sf
                    # AC Apparent Power
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[23]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VA'
                    dictM[fooName] = fooVal * m_ac_va_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[24]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VA_A'
                    dictM[fooName] = fooVal * m_ac_va_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[25]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VA_B'
                    dictM[fooName] = fooVal * m_ac_va_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[26]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VA_C'
                    dictM[fooName] = fooVal * m_ac_va_sf if fooVal < 32768 else 0.0
                    # AC Reactive Power scale factor
                    m_ac_var_sf = ModbusClientMixin.convert_from_registers([reg_block[32]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                    m_ac_var_sf = 10 ** m_ac_var_sf
                    # AC Reactive Power
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[28]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VAR'
                    dictM[fooName] = fooVal * m_ac_var_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[29]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VAR_A'
                    dictM[fooName] = fooVal * m_ac_var_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[30]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VAR_B'
                    dictM[fooName] = fooVal * m_ac_var_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[31]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_VAR_C'
                    dictM[fooName] = fooVal * m_ac_var_sf if fooVal < 32768 else 0.0
                    # AC Power Factor scale factor
                    m_ac_pf_sf = ModbusClientMixin.convert_from_registers([reg_block[37]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                    m_ac_pf_sf = 10 ** m_ac_pf_sf
                    # AC Power Factor
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[33]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_PF'
                    dictM[fooName] = fooVal * m_ac_pf_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[34]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_PF_A'
                    dictM[fooName] = fooVal * m_ac_pf_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[35]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_PF_B'
                    dictM[fooName] = fooVal * m_ac_pf_sf if fooVal < 32768 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers([reg_block[36]], ModbusClientMixin.DATATYPE.INT16, word_order="big"))
                    fooName = 'M_AC_PF_C'
                    dictM[fooName] = fooVal * m_ac_pf_sf if fooVal < 32768 else 0.0
                    # Real Energy scale factor
                    m_energy_sf = ModbusClientMixin.convert_from_registers([reg_block[54]], ModbusClientMixin.DATATYPE.INT16, word_order="big")
                    m_energy_sf = 10 ** m_energy_sf
                    # Accumulated AC Real Energy
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers(reg_block[38:40], ModbusClientMixin.DATATYPE.UINT32, word_order="big"))
                    fooName = 'M_Exported'
                    dictM[fooName] = fooVal * m_energy_sf if fooVal < 4294967295 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers(reg_block[40:42], ModbusClientMixin.DATATYPE.UINT32, word_order="big"))
                    fooName = 'M_Exported_A'
                    dictM[fooName] = fooVal * m_energy_sf if fooVal < 4294967295 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers(reg_block[42:44], ModbusClientMixin.DATATYPE.UINT32, word_order="big"))
                    fooName = 'M_Exported_B'
                    dictM[fooName] = fooVal * m_energy_sf if fooVal < 4294967295 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers(reg_block[44:46], ModbusClientMixin.DATATYPE.UINT32, word_order="big"))
                    fooName = 'M_Exported_C'
                    dictM[fooName] = fooVal * m_energy_sf if fooVal < 4294967295 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers(reg_block[46:48], ModbusClientMixin.DATATYPE.UINT32, word_order="big"))
                    fooName = 'M_Imported'
                    dictM[fooName] = fooVal * m_energy_sf if fooVal < 4294967295 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers(reg_block[48:50], ModbusClientMixin.DATATYPE.UINT32, word_order="big"))
                    fooName = 'M_Imported_A'
                    dictM[fooName] = fooVal * m_energy_sf if fooVal < 4294967295 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers(reg_block[50:52], ModbusClientMixin.DATATYPE.UINT32, word_order="big"))
                    fooName = 'M_Imported_B'
                    dictM[fooName] = fooVal * m_energy_sf if fooVal < 4294967295 else 0.0
                    fooVal = trunc_float(ModbusClientMixin.convert_from_registers(reg_block[52:54], ModbusClientMixin.DATATYPE.UINT32, word_order="big"))
                    fooName = 'M_Imported_C'
                    dictM[fooName] = fooVal * m_energy_sf if fooVal < 4294967295 else 0.0
                    # Add the ScaleFactor elements
                    dictM['M_AC_Current_SF'] = 0.0
                    dictM['M_AC_Voltage_SF'] = 0.0
                    dictM['M_AC_Frequency_SF'] = 0.0
                    dictM['M_AC_Power_SF'] = 0.0
                    dictM['M_AC_VA_SF'] = 0.0
                    dictM['M_AC_VAR_SF'] = 0.0
                    dictM['M_AC_PF_SF'] = 0.0
                    dictM['M_Energy_W_SF'] = 0.0
                    publish_metrics(dictM, 'meter', metriclabel, x, legacysupport)
                    datapoint['time'] = str(datetime.datetime.now(datetime.UTC).isoformat())
                    logger.debug(f'Meter: {metriclabel}')
                    for j, k in dictM.items():
                        logger.debug(f'  {j}: {k}')
                    logger.debug(f'Writing to Influx: {str(datapoint)}')
                    try:
                        write_point(datapoint)
                        logger.info(f'Wrote Meter {x} ({metriclabel}) datapoint to Influx.')
                    except Exception as e:
                        logger.error(f'Failed to write meter {x} ({metriclabel}) data to InfluxDB: {e}')

                else:
                    continue
     
            for x in range(1, mbbatteries+1):
                # Now loop through this for each battery that is attached.
                logger.debug(f'Battery={str(x)}')
                reg_block = {}
                dictB = {}

                # Start point is different for each battery
                if x==1:
                    reg_block = await read_regs(57666, 72, f"battery{x}")
                if x==2:
                    reg_block = await read_regs(57922, 72, f"battery{x}")
                if x==3:
                    reg_block = await read_regs(58434, 72, f"battery{x}")
                if reg_block:
                    logger.debug(f'meter reg_block: {str(reg_block)}')
                
                    # Set the Label to use for the Battery Metrics for Prometheus
                    metriclabel = dictBattery[x-1]
                    # Clear data from inverter, otherwise we publish that again!
                    datapoint = {
                        'measurement': dictBattery[x-1],
                        'fields': {}
                    }
                    
                    # Battery Rated Energy
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[0:2], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooName = 'B_Rated_Energy'
                    dictB[fooName] = fooVal
                    # Battery Max Charge Continues Power
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[2:4], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooName = 'B_Max_Charge_Continues_Power'
                    dictB[fooName] = fooVal
                    # Battery Max Discharge Continues Power
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[4:6], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooName = 'B_Max_Discharge_Continues_Power'
                    dictB[fooName] = fooVal
                    # Battery Max Charge Peak Power
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[6:8], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooName = 'B_Max_Charge_Peak_Power'
                    dictB[fooName] = fooVal
                    # Battery Max Discharge Peak Power
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[8:10], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooName = 'B_Max_Discharge_Peak_Power'
                    dictB[fooName] = fooVal
                    # Battery Average Temperature
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[42:44], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooName = 'B_Average_Temperature'
                    dictB[fooName] = fooVal
                    # Battery Max Temperature
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[44:46], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooName = 'B_Max_Temperature'
                    dictB[fooName] = fooVal
                    # Battery Instantaneous Voltage
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[46:48], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooName = 'B_Instantaneous_Voltage'
                    dictB[fooName] = fooVal
                    # Battery Instantaneous Current
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[48:50], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooName = 'B_Instantaneous_Current'
                    dictB[fooName] = fooVal
                    # Battery Instantaneous Power
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[50:52], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooName = 'B_Instantaneous_Power'
                    dictB[fooName] = fooVal
                    # Battery Lifetime Export Energy Counter
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[52:56], ModbusClientMixin.DATATYPE.UINT64, word_order="little")
                    fooName = 'B_Lifetime_Export_Energy_Counter'
                    dictB[fooName] = fooVal
                    # Battery Lifetime Import Energy Counter
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[56:60], ModbusClientMixin.DATATYPE.UINT64, word_order="little")
                    fooName = 'B_Lifetime_Import_Energy_Counter'
                    dictB[fooName] = fooVal
                    # Battery Max Energy
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[60:62], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooName = 'B_Max_Energy'
                    dictB[fooName] = fooVal
                    # Battery Available Energy
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[62:64], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooName = 'B_Available_Energy'
                    dictB[fooName] = fooVal
                    # Battery State of Health
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[64:66], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooName = 'B_State_of_Health'
                    dictB[fooName] = fooVal
                    # Battery State of Energy
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[66:68], ModbusClientMixin.DATATYPE.FLOAT32, word_order="little")
                    fooName = 'B_State_of_Energy'
                    dictB[fooName] = fooVal
                    # Battery Status
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[68:70], ModbusClientMixin.DATATYPE.UINT32, word_order="little")
                    fooName = 'B_Status'
                    dictB[fooName] = fooVal
                    # Battery Status Internal
                    fooVal = ModbusClientMixin.convert_from_registers(reg_block[70:72], ModbusClientMixin.DATATYPE.UINT32, word_order="little")
                    fooName = 'B_Status_Internal'
                    dictB[fooName] = fooVal
                    publish_metrics(dictB, 'battery', metriclabel, x, legacysupport)
                    datapoint['time'] = str(datetime.datetime.now(datetime.UTC).isoformat())
                    logger.debug(f'Battery: {metriclabel}')
                    for j, k in dictB.items():
                        logger.debug(f'  {j}: {k}')
                    logger.debug(f'Writing to Influx: {str(datapoint)}')
                    try:
                        write_point(datapoint)
                        logger.info(f'Wrote Battery {x} ({metriclabel}) datapoint to Influx.')
                    except Exception as e:
                        logger.error(f'Failed to write battery {x} ({metriclabel}) data to InfluxDB: {e}')

                else:
                    continue
           
        # InfluxDBWriteError no longer exists; remove this except block
        except IOError as e:
            logger.error(f'I/O exception during operation: {e}')
        except Exception as e:
            logger.error(f'Unhandled exception: {e}')

        if once:
            logger.info('Single poll cycle complete (--once); exiting.')
            break

        await asyncio.sleep(period)

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--influx_server', default='localhost')
    parser.add_argument('--influx_port', type=int, default=8086)
    parser.add_argument('--influx_database', default='solaredge')
    parser.add_argument('--influx_user', help='InfluxDB username')
    parser.add_argument('--influx_pass', help='InfluxDB password')
    parser.add_argument('--inverter_port', type=int, default=502, help='ModBus TCP port number to use')
    parser.add_argument('--unitid', type=int, default=1, help='ModBus unit id to use in communication')
    parser.add_argument('--meters', type=int, default=0, help='Number of ModBus meters attached to inverter (0-3)')
    parser.add_argument('--batteries', type=int, default=0, help='Number of ModBus batteries attached to inverter (0-2)')
    parser.add_argument('--prometheus_exporter_port', type=int, default=2112, help='Port on which the prometheus exporter will listen on')
    parser.add_argument('--interval', type=int, default=5, help='Time (seconds) between polling')
    parser.add_argument('--legacy_support', type=bool, default=False, help='Set to true so Meter 1 prometheus metrics start with "M_" vs "M1_"')
    parser.add_argument('inverter_ip', metavar='SolarEdge IP', help='IP address of the SolarEdge inverter to monitor')
    parser.add_argument('--debug', '-d', action='count')
    parser.add_argument('--once', action='store_true', help='Run a single poll cycle and exit, instead of looping every --interval seconds (useful for interactive debugging)')
    args = parser.parse_args()

    logging.basicConfig(format='%(asctime)s %(levelname)s %(name)s: %(message)s')
    if args.debug and args.debug >= 1:
        logging.getLogger('solaredge').setLevel(logging.DEBUG)

    print(f'*' * 60)
    print(f'* Starting parameters')
    print(f'*' * 60)
    print(f'Inverter:\tAddress: {args.inverter_ip}\n\t\tPort: {args.inverter_port}\n\t\tID: {args.unitid}')
    print(f'Meters:\t\t{args.meters}')
    print(f'InfluxDB:\tServer: {args.influx_server}:{args.influx_port}\n\t\tDatabase: {args.influx_database}')
    print(f'Prometheus:\tExporter Port: {args.prometheus_exporter_port}\n')
    print(f'Legacy Support:\t{args.legacy_support}\n')
    logger.debug(f'Starting Prometheus exporter on port {args.prometheus_exporter_port}...')
    start_http_server(args.prometheus_exporter_port)
    #define_prometheus_metrics(args.meters)
    logger.debug('Running eventloop')
    asyncio.run(write_to_influx(args.influx_server, args.influx_port, args.meters, args.batteries, args.interval, args.influx_database, args.legacy_support, args.influx_user, args.influx_pass, args.once))
