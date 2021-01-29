

try:
    from ruamel.yaml import YAML
except ImportError:
    from ruamel.yaml.main import YAML
yaml = YAML(typ="safe")
yaml.default_flow_style = False


class Router:
    def __init__(self, mqtt):
        self.hub_yaml = mqtt.hub_yaml
        self.device_id = self.hub_yaml["canvas-hub"]["device"]["id"]

    def router(self, topic, payload):
        subbed_topics = self.hub_yaml["mqtt"]["topics"]
        subbed_topics.pop('healthTopic', None)

        if topic == subbed_topics.get('allCanvasHubs'):
            print('all canvas hub topic payload: ' + payload)
        elif topic == subbed_topics.get('allDevices'):
            print('all devices topic payload: ' + payload)
        elif topic.split(subbed_topics.get('deviceRequestTopicPrefix')[0]) \
                == subbed_topics.get('deviceRequestTopicPrefix'):
            print('device request topic endpoint: ' + topic.split(subbed_topics.get('deviceRequestTopicPrefix')[1]))
            print('device request topic payload: ' + payload)
            self._requestRouter(topic, payload)
        elif topic == subbed_topics.get('deviceTopicPrefix'):
            print('device topic payload: ' + payload)

    def _requestRouter(self, topic, payload):

        if topic == '/printer/state':
            pass
        elif topic == '/printer/move':
            pass
        elif topic == '/printer/home':
            pass
        elif topic == '/printer/fan':
            pass
        elif topic == '/printer/motor':
            pass
        elif topic == '/printer/temperature':
            pass
        elif topic == '/printer/temperature':
            pass
