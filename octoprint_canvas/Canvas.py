import os
import zipfile
import json
from random import randrange
from . import MQTT
import requests
import time
import socket
import threading
from subprocess import call
from dotenv import load_dotenv
from io import BytesIO, open  # for Python 2 & 3
from future.utils import listvalues, lmap  # for Python 2 & 3
from . import constants
from . import PaletteComm
import jwt
try:
    from ruamel.yaml import YAML
except ImportError:
    from ruamel.yaml.main import YAML
yaml = YAML(typ="safe")
yaml.default_flow_style = False

env_path = os.path.abspath(".") + "/.env"
if os.path.abspath(".") is "/":
    env_path = "/home/pi/.env"
load_dotenv(env_path)
BASE_URL_API = os.getenv("DEV_BASE_URL_API", "api-dev.canvas3d.co/")

class Canvas:
    def __init__(self, plugin):
        self.logger = plugin.logger
        self._plugin_manager = plugin._plugin_manager
        self._identifier = plugin._identifier
        self._settings = plugin._settings
        self._plugin_version = plugin._plugin_version
        # self.aws_connection = False
        self.hub_registered = False  # todo: replace with self.device_registered
        self.hub_yaml = plugin.loadHubData()
        self.isHubS = False
        self.registerThread = None
        self.plugin = plugin
        self.device_registered = False
        self.path = os.path.expanduser('~') + "/.mosaicdata/"
        self.cert_path = self.path + "certificate.pem.crt"
        self.private_path = self.path + "private.pem.key"
        self.public_path = self.path + "public.pem.key"
        self.palette_comm = PaletteComm.PaletteComm(plugin)
        self.mqtt_connected = False
        if "mqtt" in self.hub_yaml and "broker" in self.hub_yaml["mqtt"] and "endpoint" in \
                self.hub_yaml["mqtt"]["broker"]:
            self.mqtt = MQTT.MQTT(plugin)
            self.mqtt.on_connection_status_change = self.onMqttConnectionChange
            self.mqtt.mqtt_connect()

    ##############
    # PRIVATE
    ##############
    def _readFile(self, path):
        data = open(path, "r")
        return data.read()

    def _writeFile(self, path, content):
        data = open(path, "w")
        data.write(content)
        data.close()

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
        hub_data_path = os.path.expanduser('~') + "/.mosaicdata/canvas-hub-data.yml"
        self._writeYAMLFile(hub_data_path, self.hub_yaml)

    def _getAuthorizationHeader(self):
        hub_token = self.hub_yaml["canvas-hub"]["token"]
        headers = {"Authorization": "Bearer %s" % hub_token}
        return headers

    def _startRegisterThread(self):
        self.logger.debug('starting registartion thread')
        if self.registerThread is None:
            self.registerThread = threading.Thread(target=self._registerDevice)
            self.registerThread.daemon = True
            self.registerThread.start()

    def _registerDevice(self):
        self.logger.info("registering device")
        while not self.device_registered:
            if not "serial-number" in self.hub_yaml["canvas-hub"]:
                self.logger.debug("No serial-number found")
                name = str(randrange(1000)) + \
                    yaml.load(self._settings.config_yaml)["server"]["secretKey"]
                #todo: dont use secret key as name
                #todo: generate a timestamped version and add a salt param to ensure uniqueness
                payload = {
                    "name": name,
                    "type": "canvas-hub",
                    "model": "diy"
                }
            else:
                self.logger.debug("Found hub serial-number")
                name = self.hub_yaml["canvas-hub"]["serial-number"]
                serialNumber = self.hub_yaml["canvas-hub"]["serial-number"]
                payload = {
                    "hostname": serialNumber + "-canvas-hub.local/",
                    "name": name,
                    "serialNumber": serialNumber,
                    "type": "canvas-hub",
                    "model": "mosaic"
                }
            self.logger.debug("update hostname")
            hostname = self._getHostname()
            if hostname:
                payload["hostname"] = hostname
            if self.isHubS:
                payload["model"] = "mosaic-s"
            self.logger.debug("Generating url")
            url = "https://" + BASE_URL_API + "devices"
            try:
                response = requests.put(url, json=payload)
                response_body = response.json()
                if response.status_code >= 400:
                    self.logger.error("error getting response")
                    time.sleep(30)
                else:
                    self.logger.debug("response successful")
                    self._saveDeviceRegistrationResponse(response_body)
                    self.device_registered = True
            except requests.exceptions.RequestException as e:
                self.logger.info(e)
                time.sleep(30)
        return

    def _saveDeviceRegistrationResponse(self, response):
        self.logger.info("Saving registration response")
        if "refreshToken" in response:
            self.logger.debug("found refresh token ... saving")
            self.hub_yaml["canvas-hub"].update(refreshToken=response["refreshToken"],
                                               accessToken=response["accessToken"],
                                               clientId=response["clientId"],
                                               device=response["device"])

            # create certs
            self._writeFile(self.cert_path, response["certificate"]["pem"])
            self._writeFile(self.private_path, response["certificate"]["privateKey"])
            self._writeFile(self.public_path, response["certificate"]["publicKey"])

            # construct topics
            device_id = self.hub_yaml["canvas-hub"]["device"]["id"]
            topic_prefix = self.hub_yaml["mqtt"]["publish"]["topicPrefix"]
            origin_name = self.hub_yaml["mqtt"]["publish"]["originName"]
            all_devices = topic_prefix + '/devices'
            all_canvas_hubs = topic_prefix + '/devices/canvas-hub'
            device_topic_prefix = topic_prefix + '/devices/' + device_id
            device_request_topic_prefix = device_topic_prefix + '/' + origin_name + '/request/#'
            broadcast_health_topic = device_topic_prefix + '/' + origin_name + '/broadcast/health'
            broadcast_state_topic = device_topic_prefix + '/' + origin_name + '/broadcast/state'
            self.hub_yaml["mqtt"]["topics"]['requests'].update(allDevices=all_devices,
                                                   allCanvasHubs=all_canvas_hubs,
                                                   deviceTopicPrefix=device_topic_prefix,
                                                   deviceRequestTopicPrefix=device_request_topic_prefix)
            self.hub_yaml["mqtt"]["topics"]['broadcasts'].update(healthTopic=broadcast_health_topic,
                                                                 stateTopic=broadcast_state_topic)
            self.device_registered = True
            self.hub_yaml["canvas-hub"].update(version=3)
            self._updateYAMLInfo()
            self.mqtt = MQTT.MQTT(self.plugin)
            self.logger.debug('calling mqtt_connect')
            self.mqtt.mqtt_connect()
        else:
            self.logger.debug("no refresh token from response")

    def _getDevice(self):
        device = self.hub_yaml["canvas-hub"]["device"]
        if "id" in device:
            url = "https://" + BASE_URL_API + "devices/" + self.hub_yaml["canvas-hub"]["device"]["id"]
            headers = {
                "content-type": "application/json",
                "Authorization": "Bearer " + self.hub_yaml["canvas-hub"]["accessToken"]
            }
            try:
                self.logger.debug("getting device by id")
                response = requests.get(url, headers=headers)
                if response.status_code >= 400:
                    self.logger.error("error getting device by id")
                    time.sleep(30)
                else:
                    self.logger.debug("device response successful")
                    self._connectMQTTClient()
            except requests.exceptions.RequestException as e:
                self.logger.error('request exception: ' + str(e))
                time.sleep(30)

    def updateUsersOnUI(self):
        self.logger.info('updating usernames in UI')
        users = []
        if ("canvas-user" in self.hub_yaml
                and "username" in self.hub_yaml["canvas-user"]):
            users = [{
                "username": self.hub_yaml["canvas-user"]["username"]
            }]
        self.updateUI({
            "command": "UpdateLinkedUsers",
            "data": {
                "users": users
            },
        })

    def onMqttConnectionChange(self, connected):
        self.logger.info('IoT status change')
        self.mqtt_connected = connected
        self.updateIotConnectionOnUI()

    def updateIotConnectionOnUI(self):
        self.logger.info('updating IoT connection status in UI')
        self.updateUI({
            "command": "UpdateIotConnection",
            "data": {
                "iotConnected": self.mqtt_connected
            },
        })

    def _streamFileProgress(self, response, filename, project_id):
        self.logger.debug("Starting stream buffer")
        self.updateUI({
            "command": "CanvasDownload",
            "data": {
                "filename": filename,
                "projectId": project_id
            },
            "status": "starting"
        })
        buffer = BytesIO()
        total_bytes = int(response.headers.get("content-length"))
        chunk_size = total_bytes // 100  # for Python 2 & 3

        for data in response.iter_content(chunk_size=chunk_size):
            buffer.write(data)
            downloaded_bytes = float(len(buffer.getvalue()))
            percentage_completion = int((downloaded_bytes / total_bytes) * 100)
            self.logger.info("%s%% downloaded" % percentage_completion)
            self.updateUI({
                "command": "CanvasDownload",
                "data": {
                    "current": percentage_completion,
                    "projectId": project_id
                },
                "status": "downloading"
            }, False)
        return buffer

    def _extractZipfile(self, buffer_file, project_id):
        zip_file = zipfile.ZipFile(buffer_file)
        filename = zip_file.namelist()[0]
        watched_path = self._settings.global_get_basefolder("watched")
        self.updateUI({
            "command": "CanvasDownload",
            "data": {
                "filename": filename,
                "projectId": project_id
            },
            "status": "received"
        })
        self.logger.info("Extracting zip file")
        zip_file.extractall(watched_path)
        zip_file.close()

    def _getHostname(self):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(('10.255.255.255', 1))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except:
            self.logger.error("Unable to get hostname")
            return None

    def _updateHostname(self, new_hostname):
        self.logger.debug("Updating Hostname: " + new_hostname)
        hub_id = self.hub_yaml["canvas-hub"]["id"]
        url = "https://" + BASE_URL_API + "hubs/" + hub_id
        headers = self._getAuthorizationHeader()
        payload = {"hostname": new_hostname}
        try:
            response = requests.post(url, json=payload, headers=headers)
            response_body = response.json()
            if response.status_code >= 400:
                self.logger.error('error getting response')
            else:
                if new_hostname:
                    self.logger.debug("Hostname updated: %s" % new_hostname)
                    self.hub_yaml["canvas-hub"]["hostname"] = new_hostname
                    self._updateYAMLInfo()
                else:
                    self.logger.debug("Deleting hostname")
                    del self.hub_yaml["canvas-hub"]["hostname"]
        except requests.exceptions.RequestException as e:
            self.logger.error(e)

    ##############
    # PUBLIC
    ##############

    # 1. SERVER STARTUP FUNCTIONS
    def checkForRuamelVersion(self):
        for path in constants.PROBLEMATIC_YAML_FILES_PATHS:
            if os.path.exists(path):
                self.logger.debug("Deleting file/directory")
                call(["rm -rf %s" % path], shell=True)

    def checkFor0cf0(self):
        if (
            os.path.isdir("/home/pi/.mosaicdata/turquoise/") and
            "hub" in self.hub_yaml["canvas-hub"] and
            self.hub_yaml["canvas-hub"]["hub"]["name"] == constants.PROBLEMATIC_HUB_VALUES["name"] and
            self.hub_yaml["canvas-hub"]["hub"]["id"] == constants.PROBLEMATIC_HUB_VALUES["id"] and
            self.hub_yaml["canvas-hub"]["token"] == constants.PROBLEMATIC_HUB_VALUES["token"]
        ):
            self.logger.debug("0cf0 found.")
            del self.hub_yaml["canvas-hub"]["hub"]
            del self.hub_yaml["canvas-hub"]["token"]
            self._updateYAMLInfo()

    def checkIfRootCertExists(self):
        root_ca_path = os.path.expanduser('~') + "/.mosaicdata/root-ca.crt"
        if not os.path.isfile(root_ca_path):
            self.logger.debug("downloading root-ca cert")
            try:
                response = requests.get(constants.ROOT_CA_CERTIFICATE)
                self._writeFile(root_ca_path, response.content.decode())
                self.logger.debug("successfully downloaded root-ca")
            except requests.exceptions.RequestException as e:
                self.logger.error('request exception: ' + str(e))
        else:
            self.logger.debug("root-ca already exists")

    def checkForRegistrationAndVersion(self):
        if self.hub_yaml["canvas-hub"]:
            if "version" in self.hub_yaml["canvas-hub"] and self.hub_yaml["canvas-hub"]["version"] == 3:
                self.logger.info("HUB version: 3")
                # todo: check if certs exist
                self.device_registered = True
                # todo: update hostname
                # todo: get registered user

            if not "version" in self.hub_yaml["canvas-hub"] or \
                    ("version" in self.hub_yaml["canvas-hub"] and
                     self.hub_yaml["canvas-hub"]["version"] == 2):
                self.logger.info("HUB version: 2")
                self.hub_yaml = constants.DEFAULT_YAML
        else:
            self.hub_yaml = constants.DEFAULT_YAML

        if not self.device_registered:
            self._startRegisterThread()

    def updatePluginVersions(self):
        updated = False
        if "versions" in self.hub_yaml:
            # canvas
            if self.hub_yaml["versions"]["canvas-plugin"] != self._plugin_version:
                self.hub_yaml["versions"]["canvas-plugin"] = self._plugin_version
                updated = True
            # palette 2
            if self._plugin_manager.get_plugin_info("palette2") and self.hub_yaml["versions"]["palette-plugin"] != self._plugin_manager.get_plugin_info("palette2").version:
                self.hub_yaml["versions"]["palette-plugin"] = self._plugin_manager.get_plugin_info("palette2").version
                updated = True
            if updated:
                self._updateYAMLInfo()

    def determineHubVersion(self):
        hub_file_path = os.path.expanduser('~') + "/.mosaicdata/canvas-hub-data.yml"
        if os.path.exists(hub_file_path):
            hub_yaml = self._loadYAMLFile(hub_file_path)
            hub_rank = hub_yaml["versions"]["global"]
            if hub_rank == "0.2.0":
                return True
        return False

    # 3. USER FUNCTIONS
    def addUser(self, loginInfo):
        if self.device_registered:
            linked = self.checkLinkedAccount()
            if not linked:
                print('device is registered and not linked')
                self.getActivationCode()
        else:
            self.updateUI({"command": "DeviceRegistrationError"})
            raise Exception(constants.HUB_NOT_REGISTERED)

    def downloadPrintFiles(self, data):
        project_id = data["projectId"]
        url = "https://slice." + BASE_URL_API + "projects/" + project_id + "/download"
        headers = self._getAuthorizationHeader()
        filename = data["filename"]
        try:
            self.logger.debug("Starting download")
            response = requests.get(url, headers=headers, stream=True)
            downloaded_file = self._streamFileProgress(response, filename, project_id)
            self._extractZipfile(downloaded_file, project_id)
        except requests.exceptions.RequestException as e:
            self.logger.error(e)

    def changeImportantUpdateSettings(self, condition):
        self.logger.debug("Changing Important Update Settings")
        self._settings.set(["importantUpdate"], condition, force=True)
        self.logger.debug(self._settings.get(["importantUpdate"]))

    def updateUI(self, data, displayLog=True):
        if displayLog:
            self.logger.debug("Sending ui update")
        self._plugin_manager.send_plugin_message(self._identifier, data)

    def checkLinkedAccount(self):
        if "linkedAccountId" in self.hub_yaml["canvas-hub"]["device"]:
            return True
        else:
            return False

    def getActivationCode(self):
        self.logger.debug('getting activation code')
        if not self.accessTokenValid():
            self.hub_yaml["canvas-hub"]["accessToken"] = self.getNewAccessToken()
        url = "https://" + BASE_URL_API + "devices/" + self.hub_yaml["canvas-hub"]["device"]["id"] + \
              "/activation-code"
        access_token = self.hub_yaml["canvas-hub"]["accessToken"]
        headers = {"Authorization": "Bearer %s" % access_token}
        try:
            response = requests.get(url, headers=headers)
            response_body = response.json()
            if response.status_code >= 400:
                self.logger.error('Error getting response: ', response_body)
            else:
                self.updateUI({"command": "newActivationCode", "data": response_body["activationCode"]})

        except requests.exceptions.RequestException as e:
            raise Exception(e)
        except jwt.ExpiredSignature:
            self.logger.debug("invalid token")

    def getNewAccessToken(self):
        self.logger.debug('getting new access token')
        url = "https://" + BASE_URL_API + "devices/" + self.hub_yaml["canvas-hub"]["device"]["id"] + "/token"
        payload = {"token": self.hub_yaml["canvas-hub"]["refreshToken"]}
        try:
            response = requests.post(url, json=payload)
            response_body = response.json()
            if not response.status_code >= 400:
                return response_body['accessToken']
        except requests.exceptions.RequestException as e:
            raise Exception(e)

    def accessTokenValid(self):
        self.logger.info('access token valid')
        public_string = "b" + self._readFile(self.public_path)

        # header, claims = jwt.verify_jwt(self.hub_yaml["canvas-hub"]["accessToken"], public_string, ['RS256'])

        # print('Headers: ' + str(header))
        # print('claims: ' + str(claims))
        # decoded_jwt = jwt.decode(self.hub_yaml["canvas-hub"]["accessToken"], public_string,
        #                          options={"verify_signature": False})
        #
        # return True if ('exp' in decoded_jwt and decoded_jwt['exp'] > int(time.time())) else False
        return False


