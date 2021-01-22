from collections import deque
import time
import json
import six
import os
import ssl
from . import constants

try:
    from ruamel.yaml import YAML
except ImportError:
    from ruamel.yaml.main import YAML
yaml = YAML(typ="safe")
yaml.default_flow_style = False

class MQTT():
    def __init__(self, plugin):
        self._mqtt = None
        self._logger = plugin._logger
        self._mqtt_connected = False
        self.hub_yaml = {}
        self._mqtt_subscriptions = []

        self._mqtt_publish_queue = deque()
        self._mqtt_subscribe_queue = deque()

        self.lastTemp = {}
        self.LWT_CONNECTED = "connected"
        self.LWT_DISCONNECTED = "disconnected"
        self.ORIGIN_NAME = "simcoe"
        self.PROTOCOL = "x-amzn-mqtt-ca"



    def _loadYAMLFile(self, yaml_file_path):
        yaml_file = open(yaml_file_path, "r")
        yaml_data = yaml.load(yaml_file)
        yaml_file.close()
        return yaml_data

    def _writeYAMLFile(self, yaml_file_path, data):
        yaml_file = open(yaml_file_path, "w")
        yaml.dump(data, yaml_file)
        yaml_file.close()

    def _updateYAMLInfo(self):
        test_data_path = os.path.expanduser('~') + "/.mosaicdata/canvas-hub-data.yml"
        self._writeYAMLFile(test_data_path, self.hub_yaml)

    def loadHubData(self):
        # self._logger.info("Loading Test data")
        hub_dir_path = os.path.expanduser('~') + "/.mosaicdata"
        hub_file_path = hub_dir_path + "/canvas-hub-data.yml"

        if not os.path.exists(hub_dir_path):
            os.mkdir(hub_dir_path)

        if not os.path.isfile(hub_dir_path):
            self._writeYAMLFile(hub_file_path, constants.DEFAULT_YAML)

        hub_yaml = self._loadYAMLFile(hub_file_path)

        if not hub_yaml:
            self._writeYAMLFile(hub_file_path, constants.DEFAULT_YAML)
            hub_yaml = self._loadYAMLFile(hub_file_path)

        return hub_yaml

    def mqtt_connect(self):
        broker_url = self.hub_yaml["mqtt"]["broker"]["url"]
        broker_port = self.hub_yaml["mqtt"]["broker"]["port"]
        broker_username = self.hub_yaml["mqtt"]["broker"]["username"]
        broker_password = self.hub_yaml["mqtt"]["broker"]["password"]
        broker_keepalive = self.hub_yaml["mqtt"]["broker"]["keepalive"]
        # broker_tls = self.hub_yaml["mqtt"]["broker"]["tls"]
        broker_tls_insecure = self.hub_yaml["mqtt"]["broker"]["tls_insecure"]
        broker_protocol = self.hub_yaml["mqtt"]["broker"]["protocol"]
        client_id = self.hub_yaml["canvas-hub"]["clientId"]
        clean_session = self.hub_yaml["mqtt"]["broker"]["clean_session"]

        lw_active = self.hub_yaml["mqtt"]["publish"]["lwActive"]
        lw_topic = self._get_topic("lw")

        if broker_url is None:
            self._logger.warn("Broker URL is None, can't connect to broker")
            return

        import paho.mqtt.client as mqtt

        protocol_map = dict(MQTTv31=mqtt.MQTTv31, MQTTv311=mqtt.MQTTv311)
        if broker_protocol in protocol_map:
            protocol = protocol_map[broker_protocol]
        else:
            protocol = mqtt.MQTTv31

        if self._mqtt is None:
            self._mqtt = mqtt.Client(client_id=client_id, protocol=protocol, clean_session=clean_session)

        if broker_username is not None:
            self._mqtt.username_pw_set(broker_username, password=broker_password)

        # tls_active = False
        # if broker_tls:
        #     tls_args = dict((key, value) for key, value in broker_tls.items() if value)
        #     ca_certs = tls_args.pop("ca_certs", None)
        #     if ca_certs:  # cacerts must not be None for tls_set to work
        #         self._mqtt.tls_set(ca_certs, **tls_args)
        #         tls_active = True

        # if broker_tls_insecure and tls_active:
        #     self._mqtt.tls_insecure_set(broker_tls_insecure)

        _retain = self.hub_yaml["mqtt"]["broker"]["retain"]
        # if lw_active and lw_topic:
        #     self._mqtt.will_set(lw_topic, self.LWT_DISCONNECTED, qos=0, retain=_retain)

        deviceTopicPrefix = self.hub_yaml["mqtt"]["publish"]["topicPrefix"] + \
            '/devices/' + self.hub_yaml["canvas-hub"]["device"]["id"]
        healthTopic = deviceTopicPrefix + '/' + self.ORIGIN_NAME + '/broadcast/health'

        self._mqtt.will_set(healthTopic, self.LWT_DISCONNECTED, qos=0, retain=_retain)

        root_ca_path = os.path.expanduser('~') + "/.mosaicdata/root-ca.crt"
        cert_path = os.path.expanduser('~') + "/.mosaicdata/certificate.pem.crt"
        private_path = os.path.expanduser('~') + "/.mosaicdata/private.pem.key"

        self._mqtt.tls_set(ca_certs=root_ca_path, certfile=cert_path, keyfile=private_path,
                           cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS, ciphers=None)

        self._mqtt.on_connect = self._on_mqtt_connect
        self._mqtt.on_disconnect = self._on_mqtt_disconnect
        self._mqtt.on_message = self._on_mqtt_message
        self._logger.info('starting MQTT connection')
        self._mqtt.connect_async(broker_url, broker_port, keepalive=broker_keepalive)
        if self._mqtt.loop_start() == mqtt.MQTT_ERR_INVAL:
            self._logger.error("Could not start MQTT connection, loop_start returned MQTT_ERR_INVAL")
        self._logger.info('MQTT connected')


    def mqtt_disconnect(self, force=False, incl_lwt=True, lwt=None):
        if self._mqtt is None:
            return

        if incl_lwt:
            if lwt is None:
                lwt = self._get_topic("lw")
            if lwt:
                _retain = self._settings.get_boolean(["broker", "retain"])
                self._mqtt.publish(lwt, self.LWT_DISCONNECTED, qos=1, retain=_retain)

        self._mqtt.loop_stop()

        if force:
            time.sleep(1)
            self._mqtt.loop_stop(force=True)

    def mqtt_publish_with_timestamp(self, topic, payload, qos=0, allow_queueing=False, timestamp=None):
        if not payload:
            payload = dict()
        if not isinstance(payload, dict):
            raise ValueError("payload must be a dict")

        if timestamp is None:
            timestamp = time.time()

        timestamp_fieldname = self._settings.get(["timestamp_fieldname"])
        payload[timestamp_fieldname] = int(timestamp)

        return self.mqtt_publish(topic, payload, qos=qos, allow_queueing=allow_queueing)

    def mqtt_publish(self, topic, payload, qos=0, allow_queueing=False):
        if not isinstance(payload, six.string_types):
            payload = json.dumps(payload)

        if not self._mqtt_connected:
            if allow_queueing:
                self._logger.debug("Not connected, enqueuing message: {topic} - {payload}".format(**locals()))
                self._mqtt_publish_queue.append((topic, payload, qos))
                return True
            else:
                return False

        _retain = self._settings.get_boolean(["broker", "retain"])
        self._mqtt.publish(topic, payload=payload, retain=_retain, qos=qos)
        self._logger.debug("Sent message: {topic} - {payload}, retain={_retain}".format(**locals()))
        return True

    def mqtt_subscribe(self, topic, callback, args=None, kwargs=None):
        if args is None:
            args = []
        if kwargs is None:
            kwargs = dict()

        self._mqtt_subscriptions.append((topic, callback, args, kwargs))

        if not self._mqtt_connected:
            self._mqtt_subscribe_queue.append(topic)
        else:
            self._mqtt.subscribe(topic)

    def mqtt_unsubscribe(self, callback, topic=None):
        subbed_topics = [subbed_topic for subbed_topic, subbed_callback, _, _ in self._mqtt_subscriptions if callback == subbed_callback and (topic is None or topic == subbed_topic)]

        def remove_sub(entry):
            subbed_topic, subbed_callback, _, _ = entry
            return not (callback == subbed_callback and (topic is None or subbed_topic == topic))

        self._mqtt_subscriptions = filter(remove_sub, self._mqtt_subscriptions)

        if self._mqtt_connected and subbed_topics:
            self._mqtt.unsubscribe(*subbed_topics)

        ##~~ mqtt client callbacks

    def _on_mqtt_connect(self, client, userdata, flags, rc):
        if not client == self._mqtt:
            return

        if not rc == 0:
            reasons = [
                None,
                "Connection to mqtt broker refused, wrong protocol version",
                "Connection to mqtt broker refused, incorrect client identifier",
                "Connection to mqtt broker refused, server unavailable",
                "Connection to mqtt broker refused, bad username or password",
                "Connection to mqtt broker refused, not authorised"
            ]

            if rc < len(reasons):
                reason = reasons[rc]
            else:
                reason = None

            self._logger.error(reason if reason else "Connection to mqtt broker refused, unknown error")
            return

        self._logger.info("Connected to mqtt broker")
        lw_active = self._settings.get_boolean(["publish", "lwActive"])
        lw_topic = self._get_topic("lw")
        _retain = self._settings.get_boolean(["broker", "retain"])
        if lw_active and lw_topic:
            self._mqtt.publish(lw_topic, self.LWT_CONNECTED, qos=1, retain=_retain)

        if self._mqtt_publish_queue:
            try:
                while True:
                    topic, payload, qos = self._mqtt_publish_queue.popleft()
                    self._mqtt.publish(topic, payload=payload, retain=_retain, qos=qos)
            except IndexError:
                # that's ok, queue is just empty
                pass

        subbed_topics = list(map(lambda t: (t, 0), {topic for topic, _, _, _ in self._mqtt_subscriptions}))
        if subbed_topics:
            self._mqtt.subscribe(subbed_topics)
            self._logger.debug("Subscribed to topics")

        self._mqtt_connected = True

    def _on_mqtt_disconnect(self, client, userdata, rc):
        if not client == self._mqtt:
            return

        if not rc == 0:
            self._logger.error("Disconnected from mqtt broker for unknown reasons (network error?), rc = {}".format(rc))
        else:
            self._logger.info("Disconnected from mqtt broker")

        self._mqtt_connected = False

    def _on_mqtt_message(self, client, userdata, msg):
        if not client == self._mqtt:
            return

        from paho.mqtt.client import topic_matches_sub
        for subscription in self._mqtt_subscriptions:
            topic, callback, args, kwargs = subscription
            if topic_matches_sub(topic, msg.topic):
                args = [msg.topic, msg.payload] + args
                kwargs.update(dict(retained=msg.retain, qos=msg.qos))
                try:
                    callback(*args, **kwargs)
                except:
                    self._logger.exception("Error while calling mqtt callback")

    def _get_topic(self, topic_type):
        sub_topic = self.hub_yaml["mqtt"]["publish"][topic_type + "Topic"]
        topic_active = self.hub_yaml["mqtt"]["publish"][topic_type + "Active"]

        if not sub_topic or not topic_active:
            return None

        return self.hub_yaml["mqtt"]["publish"]["topicPrefix"] + \
               self.hub_yaml["mqtt"]["publish"]["baseTopic"] + sub_topic

    def _is_event_active(self, event):
        for event_class, events in self.EVENT_CLASS_TO_EVENT_LIST.items():
            if event in events:
                return self._settings.get_boolean(["publish", "events", event_class])
        return self._settings.get_boolean(["publish", "events", "unclassified"])