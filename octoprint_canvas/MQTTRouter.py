import os
import cgitb
# import pyudev
# import asyncio
import datetime
import threading
import time
import requests
import zipfile
import io
import yaml
import json

cgitb.enable(format='text')

try:
    from ruamel.yaml import YAML
except ImportError:
    from ruamel.yaml.main import YAML
yaml = YAML(typ="safe")
yaml.default_flow_style = False



class Router:
    def __init__(self, mqtt, plugin):

        self.hub_yaml = mqtt.hub_yaml
        self.device_id = ''
        if "device" in  self.hub_yaml["canvas-hub"] and \
                "id" in self.hub_yaml["canvas-hub"]["device"]:
            self.device_id = self.hub_yaml["canvas-hub"]["device"]["id"]
        self._printer = plugin._printer
        self.count = 0
        self.plugin = plugin
        # self.canvas = plugin.canvas
        self.errors = plugin.errors
        self.mqtt = mqtt
        self._file_manager = plugin._file_manager
        self._broadcastStateThread = None
        self._logger = plugin._logger
        self._startBroadcastStateThread()
        self._print_job_start_time = ''
        self._print_job_start_timestamp = 0
        self._print_job_file_path = ''
        self._print_job_file_size = ''
        self._print_job_file_modified = ''
        self._motor_state = False
        self._print_job_file_name = ''
        self._fan_state = 0
        self._print_job_status_name = ''
        self._activeSetupId = ''
        self._estimated_print_time = ''
        self._filament_length = ''
        self.palette_connected = False
        self._temps = {
            "tool0": {
                "actual": 0,
                "target": 0,
            },
            "bed": {
                "actual": 0,
                "target": 0,
            },
            "chamber": {
                "actual": 0,
                "target": 0,
            }
        }



    def _startBroadcastStateThread(self):
        if self._broadcastStateThread is None:
            self._broadcastStateThread = threading.Thread(target=self._broadcast_state)
            # self._broadcastStateThread.daemon = True
            self._broadcastStateThread.start()

    def _broadcast_state(self):
        self._logger.info("broadcast state")
        time.sleep(5)
        while True:
            self._logger.info("sending broadcasting state")
            job_time = 0
            time_remaining = ''
            try:
                if self._print_job_start_timestamp != 0:
                    job_time = (time.time() - self._print_job_start_timestamp)
                job = self._printer.get_current_job()
                if "estimatedPrintTime" in job:
                    self._estimated_print_time = job['estimatedPrintTime']
                    time_remaining = self._estimated_print_time - job_time
                if "filament" in job:
                    self._filament_length = job['filament']['tool0']['length']
            except Exception as e:
                pass
                # self._logger.error('error:', e)
            try:
                get_temps = self._printer.get_current_temperatures()
                if get_temps != {}:
                    self._temps = get_temps
                if "active-setup" in self.hub_yaml["canvas-user"]:
                    self._activeSetupId = self.hub_yaml["canvas-user"]["active-setup"]["id"]
            except KeyError as e:
                self._logger.info('broadcast keyError' + str(e))

            connection = self._printer.get_current_connection()
            connected_state = True
            if connection[0] == 'Closed':
                connected_state = False
            if connection[0] == 'Cancelling':
                self._print_job_status_name = 'cancelling'
            elif connection[0] == 'Pausing':
                self._print_job_status_name = 'pausing'
            if connection[0] == 'Paused':
                self._print_job_status_name = 'paused'
            if connection[0] == 'Operational':
                self._print_job_status_name = True
            # else:
            #     self._print_job_status_name = ''
            try:
                response_body = {
                "simcoe": {
                    "job": {

                    },
                    "data": {
                        "activeSetup": {
                            "id": self._activeSetupId
                        }
                    },
                },
                "palette": {
                    "data": {
                        "connected": self.palette_connected
                    }
                },
                "printer": {
                    "data": {
                        "connected": connected_state,
                        "serial": {
                            "port": connection[1],
                            "baud": connection[2],
                        },
                        "temperature": {
                            "nozzle": [
                                {
                                    "actual": self._temps["tool0"]["actual"],
                                    "target": self._temps["tool0"]["target"],
                                },
                            ],
                            "bed": {
                                "actual": self._temps["bed"]["actual"],
                                "target": self._temps["bed"]["target"],
                            },
                            "chamber": {
                                "actual": self._temps["chamber"]["actual"],
                                "target": self._temps["chamber"]["target"],
                            },
                        },
                        "position": [
                            {
                                "x": 25.2,
                                "y": 18.8,
                                "z": 10.2,
                                "e": 0.1,
                                "f": 1,
                            },
                        ],
                        "fan": self._fan_state,
                        "motor": self._motor_state,
                    },
                    "job": {
                        "name": self._print_job_file_name,
                        "progress": 0,
                        "time": {
                            "start": self._print_job_start_time,
                            "finish": ""
                        },
                        "status": {
                            "name": self._print_job_status_name,
                            "progress": 0,
                            "data": {

                            },
                            "finished": False,
                            "status": {

                            }
                        },
                        "data": {
                            "time": self._estimated_print_time,
                            "timeRemaining": time_remaining,
                            "filament": {
                                "length": self._filament_length,
                                "volume": 0,
                            },
                            "file": {
                                "path": self._print_job_file_path,
                                "size": self._print_job_file_size,
                                "date": self._print_job_file_modified,
                            },
                        },
                    },
                }
            }
            except Exception as error:
                self._logger.info('keyError: ' + str(error))

            if "mqtt" in self.hub_yaml:
                broadcast_state_topic = self.hub_yaml["mqtt"]["topics"]["broadcasts"]["stateTopic"]
                response_msg = {
                    "header": {
                        "originID": "simcoe",
                        "msgID": datetime.datetime.utcnow().isoformat()[:-3] + 'Z'
                    },
                    "payload": {
                        "status": 200,
                        "body": response_body,
                    },
                }
                self.mqtt.mqtt_publish(broadcast_state_topic, response_msg)
                time.sleep(5)

    def router(self, topic, msg):
        try:
            subbed_topics = self.hub_yaml["mqtt"]["topics"]["requests"]
            request_prefix = str(subbed_topics.get("deviceRequestTopicPrefix")).split('/#')[0]
            request_topic = self._removePrefix(topic, request_prefix)
            if topic == subbed_topics.get('allCanvasHubs'):
                pass
            elif topic == subbed_topics.get('allDevices'):
                pass
            elif topic.startswith(request_prefix):
                self._requestRouter(request_topic, msg)
            elif topic == subbed_topics.get('deviceTopicPrefix'):
                if msg["type"] == "ACCOUNT_LINKED":
                    self.hub_yaml["canvas-user"] = msg["payload"]["user"]
                    self._updateYAMLInfo()
                    self.plugin.canvas.updateUI({
                        "command": "UserConnectedToHUB",
                        "data": self.hub_yaml["canvas-user"]
                    })
                elif msg["type"] == "ACCOUNT_UNLINKED":
                    self.hub_yaml["canvas-user"] = msg["payload"]
                    self._updateYAMLInfo()
                    self.plugin.canvas.updateUI({
                        "command": "UserDeleted",
                        "data": self.hub_yaml["canvas-user"]
                    })
                pass
        except ValueError as valError:
            self.errors.errorHandler(valError)
            pass


    def _writeYAMLFile(self, yaml_file_path, data):
        yaml_file = open(yaml_file_path, "w")
        yaml.dump(data, yaml_file)
        yaml_file.close()

    def _loadYAMLFile(self, yaml_file_path):
        yaml_file = open(yaml_file_path, "r")
        yaml_data = yaml.load(yaml_file)
        yaml_file.close()
        return yaml_data

    def _updateYAMLInfo(self):
        test_data_path = os.path.expanduser('~') + "/.mosaicdata/canvas-hub-data.yml"
        self._writeYAMLFile(test_data_path, self.hub_yaml)

    def _requestRouter(self, topic, msg):
        try:
            self._logger.info('--------------------')
            print('topic: '+ topic)
            print('payload["payload"]: ', msg['payload'])
#             print('payload["payload"]["query"]["z"]: ', msg['payload']["query"]["z"])
            self._logger.info('--------------------')
        except Exception as e:
            self._logger.error(e)
        try:
            req_origin_id = msg["header"]["originID"]
            device_id = self.hub_yaml["canvas-hub"]["device"]["id"]
            response_topic = 'canvas-development/devices/' + device_id + '/' + req_origin_id + '/response' + topic
            req_msg_id = msg["header"]["msgID"]
            response_status = 204
            response_body = {
                "response": "No Content"
            }
            if topic == '/state':
                response_status = 200

                get_temps = self._printer.get_current_temperatures()
                if get_temps != {}:
                    self._temps = get_temps
                connection = self._printer.get_current_connection()
                self._logger.info('----------: ' + connection[0])
                connectedState = True
                if connection[0] == 'Closed':
                    connectedState = False
                if connection[0] == 'Cancelling':
                    self._print_job_status_name = 'cancelling'
                elif connection[0] == 'Pausing':
                    self._print_job_status_name = 'pausing'
                if connection[0] == 'Paused':
                    self._print_job_status_name = 'paused'
                # else:
                #     self._print_job_status_name = ''

                self._logger.info('get state: ' + self._print_job_file_name)
                response_body = {
                    "simcoe": {
                        "job": {

                        },
                        "data": {
                            "activeSetup": {
                                'id': self._activeSetupId
                            }
                        },
                    },
                    "palette": {},
                    "printer": {
                        "job": {
                            "name": self._print_job_file_name,
                            "progress": 0,
                            "time": {
                                "start": self._print_job_start_time,
                                "finish": ""
                            },
                            "status": {
                                "name": self._print_job_status_name,
                                "progress": 0,
                                "data": {

                                },
                                "finished": False,
                                "status": {

                                }
                            },
                            "data": {
                                "time": 8811,
                                "timeRemaining": 12345,
                                "filament": {
                                    "length": 810,
                                    "volume": 5.36,
                                },
                                "file": {
                                    "path": self._print_job_file_path,
                                    "size": self._print_job_file_size,
                                    "date": self._print_job_file_modified,
                                },
                            },
                        },
                        "data": {
                            "connected": connectedState,
                            "serial": {
                                "port": connection[1],
                                "baud": connection[2],
                            },
                            "temperature": {
                                "nozzle": [
                                    {
                                        "actual": self._temps["tool0"]["actual"],
                                        "target": self._temps["tool0"]["target"],
                                    },
                                ],
                                "bed": {
                                    "actual": self._temps["bed"]["actual"],
                                    "target": self._temps["bed"]["target"],
                                },
                                "chamber": {
                                    "actual": self._temps["chamber"]["actual"],
                                    "target": self._temps["chamber"]["target"],
                                },
                            },
                            "position": [
                                {
                                    "x": 25.2,
                                    "y": 18.8,
                                    "z": 10.2,
                                    "e": 0.1,
                                    "f": 1,
                                },
                            ],
                            "fan": self._fan_state,
                            "motor": self._motor_state,
                        },
                    }
                }

                pass
            elif topic == '/printer/move':
                self._logger.info('moving print head')
                print('payload: ', msg["payload"])
                self._logger.info('initilize vars')
                f, x, y, z, e = 51, 0, 0, 0, 0
                if "f" in msg["payload"]["query"]:
                    f = msg["payload"]["query"]["f"] * 100
                self._logger.info('setting feed rate: ' + str(f))
                self._printer.feed_rate(f)
                self._logger.info('done setting feed rate')
                if "x" in msg["payload"]["query"]:
                    x = msg["payload"]["query"]["x"]
                if "y" in msg["payload"]["query"]:
                    y = msg["payload"]["query"]["y"]
                if "z" in msg["payload"]["query"]:
                    z = msg["payload"]["query"]["z"]
                self._logger.info('starting jog')
#                 self._logger.info('jogging printer: ' + str(x), ',' + str(y) + ',' + str(z))
                self._printer.jog(axes={"x": x, "y": y, "z": z}, speed=20000, relative=True)
                if "e" in msg["payload"]["query"]:
                    self._logger.info('extruding/retracting: ' + str(e))
                    e = msg["payload"]["query"]["e"]
                self._printer.extrude(e)
                self._logger.info('done moving print head')
                pass
            elif topic == '/printer/home':
                axes = msg["payload"]["query"]["axes"]
                if not axes:
                    axes = ['x', 'y', 'z']
                self._printer.home(axes)
                pass
            elif topic == '/printer/fan':
                speed = msg["payload"]["query"]["speed"]
                if speed == 0:
                    self._printer.commands("M107")
                elif 0 < speed < 100:
                    self._printer.commands("M106 S" + str(255*speed*.01))
                self._fan_state = speed # todo: fix with future ack from printer
                pass
            elif topic == '/printer/motor':
                if msg["payload"]["query"]["on"]:
                    self._printer.commands("M17")  # enable motors
                    self._motor_state = True # todo: fix with future ack from printer
                else:
                    self._printer.commands("M18")  # disable motors
                    self._motor_state = False # todo: fix with future ack from printer
                pass
            elif topic == '/printer/temperature':

                if "query" in msg["payload"]:
                    if "bed" in msg["payload"]["query"]:
                        self._printer.set_temperature(heater='bed', value=msg["payload"]["query"][
                            "bed"])
                    if "chamber" in msg["payload"]["query"]:
                        self._printer.set_temperature(heater='chamber', value=msg["payload"][
                            "query"]["chamber"])
                    if "nozzle" in msg["payload"]["query"]:
                        self._printer.set_temperature(heater='tool0', value=msg["payload"]["query"][
                            "nozzle"][0])

                pass
            elif topic == '/printer/start':
                path = msg["payload"]["query"]["path"]
                # self._printer.select_file(path, printAfterSelect=True)
                # todo: ensure all files are available - bring them in locally if needed

                path = msg["payload"]["query"]["path"]

                legs = path.split('/')
                local_path = '/home/pi/.octoprint/uploads/' + legs[len(legs) - 1]
                self._printer.select_file(local_path, sd=False, printAfterSelect=True)

                self._print_job_start_time = datetime.datetime.utcnow().isoformat()[:-3] + 'Z'
                self._print_job_start_timestamp = time.time()
                self._print_job_file_path = path
                self._print_job_file_size = os.path.getsize(local_path)
                timestamp = os.path.getmtime(local_path)
                self._print_job_status_name = 'start'

                self._print_job_file_modified = datetime.datetime.fromtimestamp(
                    timestamp).isoformat()[:-3] + 'Z'

                self._print_job_file_name = legs[len(legs) - 1]
                self._logger.info('start print: ' + self._print_job_file_name)
                pass
            elif topic == '/printer/cancel':
                self._printer.cancel_print()
                self._print_job_start_time = ''
                self._print_job_file_path = ''
                self._print_job_file_size = ''
                self._print_job_file_modified = ''
                self._print_job_file_name = ''
                self._print_job_status_name = ''
                pass
            elif topic == '/printer/pause':
                printer_state = self._printer.get_state_id()
                # todo: if printer state is not operational or printing
                self._print_job_status_name = 'pausing'

                # todo: wait for the printer to actual finish pausing.
                self._printer.pause_print()
                pass
            elif topic == '/printer/resume':
                printer_state = self._printer.get_state_id()
                # todo: if printer state is paused
                self._printer.resume_print()
                self._print_job_status_name = ''


                pass
            elif topic == '/command':
                self._printer.commands(msg["payload"]["query"]["command"])
                # transport = self._printer.get_transport()
                # if transport is not None:
                #     response_body = transport.read(8).decode('utf-8')
                pass
            elif topic == '/storage':
                path = None

                if "query" in msg["payload"] and "path" in msg["payload"]["query"]:
                    path = msg["payload"]["query"]["path"]
                method = msg["payload"]["method"]
                if method == 'put':
                    if "s3path" in msg["payload"]["query"]:
                        r = requests.get(msg["payload"]["query"]['s3path'])
                        z = zipfile.ZipFile(io.BytesIO(r.content))
                        z.extractall("/home/pi/.octoprint/uploads")
                        response_status = 200
                        response_body = {
                            path: path
                        }
                    pass
                elif method == 'get':
                    return_devices = ["/"]
                    # todo: fix external drive locations
                    response_status = 200
                    response_body = {
                        "response": return_devices
                    }
                    pass
                elif method == 'post':
                    path = ''
                    drive = "Device"
                    if "path" in msg["payload"]["query"]:
                        response_body1 = {}
                        response_status1 = 200
                        path = msg["payload"]["query"]["path"]
                        legs = path.split('/')
                        if legs[0] == '' and legs[len(legs) - 1] == '':
                            content = self._file_manager.list_files(path=path)
                            if "local" in content:
                                response = []
                                for name, file in enumerate(content["local"]):
                                    date = ''
                                    if "date" in content["local"][file]:
                                        date = datetime.datetime.fromtimestamp(int(
                                            content["local"][file]["date"])).isoformat()[:-3] +\
                                                                               'Z'
                                    if content["local"][file]["type"] == 'folder':
                                        file = file + '/'
                                    response.append({
                                        "name": file,
                                        "dateModified": date
                                    })
                                    response_status1 = 200
                                    response_body1 = response
                                    # todo: response.files
                        response_body = response_body1
                        response_status = response_status1

                    if "edit" in msg["payload"]["query"]:
                        path = msg["payload"]["query"]["edit"]["path"]

                        new_path = msg["payload"]["query"]["edit"]["newPath"]
                        os.rename('/home/pi/.octoprint/uploads' + path,
                                  '/home/pi/.octoprint/uploads' + new_path)

                        response_status = 200
                        legs = new_path.split('/')
                        new_local_path = '/home/pi/.octoprint/uploads/' + legs[len(legs) - 1]

                        timestamp = os.path.getmtime(new_local_path)
                        timestamp = datetime.datetime.fromtimestamp(timestamp).isoformat()[:-3] + 'Z'
                        response_body = {
                            "name": legs[len(legs) - 1],
                            "dateModified":  timestamp
                        }
                    else:
                        pass
                elif method == 'delete':
                    pass
                pass
            elif topic == '/calibration':
                method = msg["payload"]["method"]
                if method == 'GET':
                    pass
                elif method == 'POST':
                    pass
                pass
            elif topic == '/printer/connect':
                port = None
                baudrate = None
                if not msg["payload"]["query"]["autoConnect"]:
                    if "baudrate" in msg["payload"]["query"]:
                        if msg["payload"]["query"]["baudrate"] != "auto":
                            baudrate = int(msg["payload"]["query"]["baudrate"])
                    if msg["payload"]["query"]["comPort"] != "auto":
                        port = msg["payload"]["query"]["comPort"]
                self._printer.connect(port=port, baudrate=baudrate)
                pass
            elif topic == '/palette/connect':
                print('palette connect')
                self.plugin.canvas.palette_comm.send_message('connect')

            elif topic == '/printer/disconnect':
                self._printer.disconnect()
                pass
            elif topic == '/scan-com-ports':
                connection_options = self._printer.get_connection_options()
                response_status = 200
                response_body = {
                    "response": connection_options["ports"]
                }
                pass
            elif topic == '/update-active-setup':
                setup_id = msg["payload"]["query"]["id"]
                self.hub_yaml["canvas-user"]["active-setup"] = {}
                self.hub_yaml["canvas-user"]["active-setup"]["id"] = setup_id.encode('ascii')
                self._logger.info('activeSetup ' + str(self.hub_yaml["canvas-user"][
                                                           "active-setup"]))
                self._activeSetupId = self.hub_yaml["canvas-user"]["active-setup"]["id"]
                self._updateYAMLInfo()
            self._logger.info('Response Body:' + str(response_body))
            self._publishResponse(response_topic, req_msg_id, response_body, response_status)
        except ValueError as valError:
            self.errors.errorHandler(valError)
            pass

    def _removePrefix(self, text, prefix):
        if text.startswith(prefix):
            return text[len(prefix):]
        return text

    def _publishResponse(self, response_topic, req_msg_id, response_body, response_status):
        response_msg = {
            "header": {
                "originID": "simcoe",
                "msgID": req_msg_id
            },
            "payload": {
                "status": response_status,
                "body": response_body,
            },
        }
        self.mqtt.mqtt_publish(response_topic, response_msg)