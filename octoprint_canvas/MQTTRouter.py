
import cgitb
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
        self.device_id = self.hub_yaml["canvas-hub"]["device"]["id"]
        self._printer = plugin._printer
        self.count = 0
        self.canvas = plugin.canvas
        self.errors = plugin.errors
        self.mqtt = mqtt

    def router(self, topic, payload):
        try:
            subbed_topics = self.hub_yaml["mqtt"]["topics"]
            subbed_topics.pop('healthTopic', None)
            request_prefix = str(subbed_topics.get("deviceRequestTopicPrefix")).split('/#')[0]
            request_topic = self._removePrefix(topic, request_prefix)
            if topic == subbed_topics.get('allCanvasHubs'):
                pass
            elif topic == subbed_topics.get('allDevices'):
                pass
            elif topic.startswith(request_prefix):
                self._requestRouter(request_topic, payload)
            elif topic == subbed_topics.get('deviceTopicPrefix'):
                pass
        except ValueError as valError:
            self.errors.errorHandler(valError)
            pass

    def _requestRouter(self, topic, msg):
        req_origin_id = msg["header"]["originID"]
        device_id = self.hub_yaml["canvas-hub"]["device"]["id"]
        response_topic = 'canvas-development/devices/' + device_id + '/' + req_origin_id + '/response' + topic
        req_msg_id = msg["header"]["msgID"]
        response_status = 204
        response_body = {
            "response": "No Content"
        }
        if topic == '/printer/state':
            response_body = {
                "simcoe": {

                },
                "palette": {

                },
                "printer": {

                }
            }
            pass
        elif topic == '/printer/move':
            f, x, y, z, e = 1, 0, 0, 0, 0
            if "f" in msg["payload"]["query"]:
                f = msg["payload"]["query"]["f"]
            self._printer.feed_rate(f)
            if "x" in msg["payload"]["query"]:
                x = msg["payload"]["query"]["x"]
            if "y" in msg["payload"]["query"]:
                y = msg["payload"]["query"]["y"]
            if "z" in msg["payload"]["query"]:
                z = msg["payload"]["query"]["z"]
            self._printer.jog(axes={"x": x, "y": y, "z": z}, relative=True)
            if "e" in msg["payload"]["query"]:
                e = msg["payload"]["query"]["e"]
            self._printer.extrude(e)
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
            pass
        elif topic == '/printer/motor':
            if msg["payload"]["query"]["on"]:
                self._printer.commands("M17")  # enable motors
            else:
                self._printer.commands("M18")  # disable motors
            pass
        elif topic == '/printer/temperature':
            self._printer.set_temperature(heater='tool0', value=msg["payload"]["query"]["nozzle"][0])
            pass
        elif topic == '/printer/start':
            # todo: ensure all files are locally available
            path = msg["payload"]["query"]["filepath"]
            self._printer.select_file()
            pass
        elif topic == '/printer/cancel':
            self._printer.cancel_print()
            pass
        elif topic == '/printer/pause':
            printer_state = self._printer.get_state_id()
            # todo: if printer state is not operational or printing
            self._printer.pause_print()
            pass
        elif topic == '/printer/resume':
            printer_state = self._printer.get_state_id()
            # todo: if printer state is paused
            self._printer.resume_print()
            pass
        elif topic == '/command':
            self._printer.commands(msg["payload"]["query"]["command"])
            pass
        elif topic == '/storage':
            method = msg["payload"]["method"]
            if method == 'PUT':
                pass
            elif method == 'GET':
                pass
            elif method == 'POST':
                pass
            elif method == 'DELETE':
                pass
            # todo: compose storage paths
            pass
        elif topic == '/calibration':
            method = msg["payload"]["method"]
            if method == 'GET':
                pass
            elif method == 'POST':
                pass
            pass
        self._publishResponse(response_topic, req_msg_id, response_body, response_status)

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