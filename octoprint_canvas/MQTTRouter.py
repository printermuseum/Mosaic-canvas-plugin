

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

    def router(self, topic, payload):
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

    def _requestRouter(self, topic, payload):
        if topic == '/printer/state':
            pass
        elif topic == '/printer/move':
            x = payload["payload"]["query"]["move"][0]["x"]
            y = payload["payload"]["query"]["move"][0]["y"]
            z = payload["payload"]["query"]["move"][0]["z"]
            self._printer.jog(axes={"x": x, "y": y, "z": z}, relative=True)
            pass
        elif topic == '/printer/home':
            pass
        elif topic == '/printer/fan':
            pass
        elif topic == '/printer/motor':
            pass
        elif topic == '/printer/temperature':
            self._printer.set_temperature(heater='tool0', value=payload["payload"]["query"]["temperature"]["nozzle"][0])
            pass
        elif topic == '/printer/start':
            pass
        elif topic == '/printer/cancel':
            pass
        elif topic == '/printer/pause':
            pass
        elif topic == '/printer/resume':
            pass
        elif topic == '/command':
            self._printer.commands(payload["payload"]["query"]["command"])
            pass
        elif topic == '/storage':
            pass
        elif topic == '/calibration':
            pass

    def _removePrefix(self, text, prefix):
        if text.startswith(prefix):
            return text[len(prefix):]
        return text
