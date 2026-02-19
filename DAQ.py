# %%
#
#
# ------------------------------------------------------------------------
# RUNNING MEASURING THREAD.
# ------------------------------------------------------------------------
#
#
# IMPORT and CONNECT
import logging
import queue
import sys
import threading
import time

import matplotlib.pyplot as plt
import numpy as np
import pyvisa as visa
import yaml
from influxdb_client_3 import InfluxDBClient3


def setup():
    # CLEAR and RESET
    v34970A_2.timeout = 10000
    v34970A_2.write("*CLS")  # clear
    v34970A_2.write("*RST")  # reset
    v34970A_2.write("*TST?")
    assert int(v34970A_2.read()) == 0, "Self-test failed. "
    v34970A_2.write("*IDN?")
    print(v34970A_2.read())
    v34970A_2.write("DISP OFF")

    # CONFIGURE CHANNELS and SCANS
    v34970A_2.write(f"CONF:VOLT:DC {measurement_range}, " + scanlist)
    v34970A_2.write("FORM:READ:TIME ON")
    v34970A_2.write(f"SENS:VOLT:DC:NPLC {integration_time}, " + scanlist)
    v34970A_2.write("ROUTE:SCAN " + scanlist)
    v34970A_2.write("TRIG:SOUR IMM")
    v34970A_2.write(f"TRIG:COUN {triggers}")


def measuring():
    i = 0
    try:
        while i != rounds and not stop_event.is_set():
            try:
                timestamp = time.time()
                v34970A_2.write("INIT")
                data = v34970A_2.query("FETC?")
                q.put({"data": data, "timestamp": timestamp})
                i += 1

            except Exception:
                logging.exception("Error measuring/fetching data.")
                time.sleep(10)

    finally:
        v34970A_2.close()
        rm.close()

        q.put("Finished.")
        print("Connection to DAQ closed.")


def store_point(item):
    points = np.array([float(x) for x in item["data"].split(",")])
    points = points.reshape(-1, 2 * ch_number)

    if store_influx:
        for i in range(ch_number):
            timepoints = [
                int((x + item["timestamp"]) * 1e9) for x in points[:, 2 * i + 1]
            ]
            influxpoint = "\n".join(
                f"beclab,sensor=channel_{channelnumbers[i]},device={channeldevices[i]},purpose={channelpurpose[i]} voltage={x} {y}"
                for x, y in zip(points[:, i * 2], timepoints)
            )
            try:
                client.write(influxpoint)
            except Exception as e:
                logging.exception("Error writing to Influx: %s", e)

    else:
        for j in range(ch_number * 2):
            if j % 2 == 0:
                channeldata[keys[j]].extend(points[:, j])
            else:
                channeldata[keys[j]].extend(
                    points[:, j]
                    + item["timestamp"] * unix_time
                    + (
                        (1 - unix_time) * channeldata[keys[j]][-1]
                        if channeldata[keys[j]]
                        else 0
                    )
                )


def main():
    while not stop_event.is_set():
        try:
            item = q.get(block=False)
        except queue.Empty:
            time.sleep(0.2)
            continue
        try:
            if item == "Finished.":
                break
            store_point(item)

        except Exception as e:
            logging.exception("Error storing data point: %s", e)


if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
        handlers=[logging.FileHandler("loggingDAQ.log"), logging.StreamHandler()],
    )

    # yamlfile = {
    #     "channels": [
    #         {"number": 201, "device": "DAQ970A", "purpose": "sth1"},
    #         {"number": 202, "device": "DAQ970A", "purpose": "sth2"},
    #         {"number": 204, "device": "DAQ970A", "purpose": "CoolingPower"},
    #     ],
    #     "triggers": 1000,  # datapoints between fetchings
    #     "rounds": -1,  # -1 for infinite rounds
    #     "integration_time_in_PLC": 0.01,
    #     "unix_time": True,
    #     "store_influx": True,  # requires unix time !
    #     "measurement_range": "AUTO",
    # }

    # with open("DAQ_config.yaml", "w") as f:
    #     yaml.dump(yamlfile, f)

    with open(r"DAQ_config.yaml", "r") as g:
        config = yaml.safe_load(g)
    print(str(config))
    channelnumbers = [ch["number"] for ch in config["channels"]]
    channeldevices = [ch["device"] for ch in config["channels"]]
    channelpurpose = [ch["purpose"] for ch in config["channels"]]
    rounds = config["rounds"]
    triggers = config["triggers"]
    integration_time = config["integration_time_in_PLC"]
    unix_time = config["unix_time"]
    store_influx = config["store_influx"]
    measurement_range = config["measurement_range"]

    if store_influx:
        url = (
            "http://localhost:8181"  # has to be localhost not 0s (or analysis comp. ip)
        )
        token = "apiv3_WkG9pRbJignaObShyCqzdL6_t9JAldgL1ABgg01JVh8DUtzjKmGCNp7HcOOvn1LG9s3rQsdzgasQqzpgBLjvgw"
        client = InfluxDBClient3(host=url, token=token, database="beclogs")

    rm = visa.ResourceManager()
    v34970A_2 = rm.open_resource("TCPIP0::192.168.0.53::inst0::INSTR")

    scanlist = "(@" + ",".join(str(n) for n in channelnumbers) + ")"

    ch_number = len(channelnumbers)
    channeldata = {}

    for i in channelnumbers:
        channeldata[f"ch_{i}"] = []
        channeldata[f"time_{i}"] = []

    keys = list(channeldata.keys())
    q = queue.Queue()
    stop_event = threading.Event()
    setup()

    try:
        measurement = threading.Thread(target=measuring)
        measurement.start()
        main()

    except KeyboardInterrupt:
        print("Program stopped by user. Please wait.")
        logging.info("Program manually stopped with Ctrl+C. Please wait.")
        stop_event.set()

    finally:
        measurement.join()
        print("All done.")

        if not store_influx:
            for i in channelnumbers:
                plt.plot(
                    channeldata[f"time_{i}"],
                    channeldata[f"ch_{i}"],
                    label=f"channel {i}",
                    marker="x",
                )
            plt.legend()

        # time201 = channeldata['time_201']
        # gaps = [time201[i+1]-time201[i] for i in range(len(time201)-1)]
        # xaxis = np.arange(0,len(gaps))
        # print(len(gaps),len(xaxis))
        # plt.scatter(xaxis, np.array(gaps)*1000,color='tab:orange')

        # time202 = channeldata['time_202']
        # gaps2 = [time202[i+1]-time202[i] for i in range(len(time202)-1)]
        # xaxis2 = np.arange(0,len(gaps2))
        # print(len(gaps2),len(xaxis2))
        # plt.scatter(xaxis2, np.array(gaps2)*1000,s=15,color='tab:blue')

        # plt.ylabel('Time between data points (ms)')
        # plt.xlabel('# of data point')
        # plt.title(f'231 Hz External Trigger')


# %%
# %%
# %%
# %%
# %%
# %%
# %%
# %%
# %%
# %%
# %%
# %%
# %%
# %%
# %%
# with open("loggingDAQ.log", "r") as f:
#     for line in f:
#         print(line.strip())
# %%
