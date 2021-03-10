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
from . import Shadow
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

class Canvas():
    def __init__(self, plugin):
        self._logger = plugin._logger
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
        if "mqtt" in self.hub_yaml and "broker" in self.hub_yaml["mqtt"] and "endpoint" in \
                self.hub_yaml["mqtt"]["broker"]:
            self.mqtt = MQTT.MQTT(plugin)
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
        if self.registerThread is None:
            self.registerThread = threading.Thread(target=self._registerDevice)
            self.registerThread.daemon = True
            self.registerThread.start()

    def _registerDevice(self):
        self._logger.info("Registering Device")
        while not self.device_registered:
            self._logger.info("Device not previously registered")
            self._logger.info("Registering Device (HUB V3)")
            self._logger.info('hubyaml: ', self.hub_yaml)
            if not "serial-number" in self.hub_yaml["canvas-hub"]:
                self._logger.info("No serial-number found in hub yaml")

                name = str(randrange(1000)) + \
                    yaml.load(self._settings.config_yaml)["server"]["secretKey"]
                payload = {
                    "name": name,
                    "type": "canvas-hub",
                    "model": "diy"
                }
            else:
                self._logger.info("Found hub serial-number")
                name = self.hub_yaml["canvas-hub"]["serial-number"]
                serialNumber = self.hub_yaml["canvas-hub"]["serial-number"]
                payload = {
                    "hostname": serialNumber + "-canvas-hub.local/",
                    "name": name,
                    "serialNumber": serialNumber,
                    "type": "canvas-hub",
                    "model": "mosaic"
                }
            self._logger.info("update hostname")
            hostname = self._getHostname()
            if hostname:
                payload["hostname"] = hostname
            if self.isHubS:
                payload["model"] = "mosaic-s"
            self._logger.info("Generate url")
            url = "https://" + BASE_URL_API + "devices"
            try:
                self._logger.info("Try making request to devices api")
                response = requests.put(url, json=payload)
                response_body = response.json()
                if response.status_code >= 400:
                    self._logger.info("error")
                    self._logger.info(response_body)
                    time.sleep(30)
                else:
                    self._logger.info("response below 400")
                    self._saveDeviceRegistrationResponse(response_body)
                    self.device_registered = True
            except requests.exceptions.RequestException as e:
                self._logger.info(e)
                time.sleep(30)
        return

    def _saveDeviceRegistrationResponse(self, response):
        self._logger.info("Saving device registration response")
        self._logger.info(response)
        if "refreshToken" in response:
            self._logger.info("found refresh token ... saving")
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

            self._logger.info('hub.yaml: ', str(self.hub_yaml["canvas-hub"]))
            self.mqtt = MQTT.MQTT(self.plugin)
            self._logger.info('calling mqtt_connect')
            self.mqtt.mqtt_connect()
        else:
            self._logger.info("no refresh token from response")

    def _getDevice(self):
        device = self.hub_yaml["canvas-hub"]["device"]
        if "id" in device:
            url = "https://" + BASE_URL_API + "devices/" + self.hub_yaml["canvas-hub"]["device"]["id"]
            headers = {
                "content-type": "application/json",
                "Authorization": "Bearer " + self.hub_yaml["canvas-hub"]["accessToken"]
            }
            try:
                self._logger.info("Try making get device by id request")
                response = requests.get(url, headers=headers)
                if response.status_code >= 400:
                    self._logger.info("error")
                    time.sleep(30)
                else:
                    self._logger.info("response below 400")
                    self._logger.info("response" + response)
                    self._connectMQTTClient()
                    # self._saveDeviceResponse(self, response)
            except requests.exceptions.RequestException as e:
                self._logger.info(e)
                time.sleep(30)

    # def _verifyUserInYAML(self, data):
    #     registeredUsers = self.hub_yaml["canvas-users"]
    #     if data["id"] not in registeredUsers:
    #         self._logger.info("User is not registered to HUB yet.")
    #         self._registerUserToHub(data)
    #     else:
    #         self.updateUI({"command": "UserAlreadyExists", "data": data})
    #         raise Exception(constants.USER_ALREADY_LINKED)

    # def _registerUserToHub(self, data):
    #     hub_id = self.hub_yaml["canvas-hub"]["id"]  # todo: remove canvas-hub['id'] and use device['id']
    #     url = "https://" + BASE_URL_API + "hubs/" + hub_id + "/register"  # todo: use new linking deviced api endpoint
    #     headers = self._getAuthorizationHeader()
    #     payload = {"userToken": data["token"]}
    #     try:
    #         response = requests.post(url, json=payload, headers=headers)
    #         response_body = response.json()
    #         if response.status_code >= 400:
    #             self._logger.info(response_body)
    #         else:
    #             if "token" in data:
    #                 del data["token"]
    #             self.hub_yaml["canvas-users"][data["id"]] = data
    #             self._updateYAMLInfo()
    #             self._updateUsersOnUI()
    #             if not self.aws_connection:
    #                 self._makeShadowDeviceClient()
    #             self.updateUI({"command": "UserConnectedToHUB", "data": data})
    #     except requests.exceptions.RequestException as e:
    #         raise Exception(e)

    def _updateUsersOnUI(self):
        # make a list of usernames
        if "canvas-user" in self.hub_yaml:
            usersValueList = listvalues(self.hub_yaml["canvas-user"])  # for Python 2 & 3
            list_of_users = lmap(lambda user: {key: user[key] for key in ["username"]}, usersValueList)  # for Python 2 & 3
            self._logger.info('~~~~~~~~~')
            self._logger.info('list of users: ', list_of_users)
            self.updateUI({"command": "DisplayRegisteredUsers", "data": list_of_users})

    def _streamFileProgress(self, response, filename, project_id):
        self._logger.info("Starting stream buffer")
        self.updateUI({
            "command": "CANVASDownload",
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
            self._logger.info("%s%% downloaded" % percentage_completion)
            self.updateUI({
                "command": "CANVASDownload",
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
            "command": "CANVASDownload",
            "data": {
                "filename": filename,
                "projectId": project_id
            },
            "status": "received"
        })
        self._logger.info("Extracting zip file")
        zip_file.extractall(watched_path)
        zip_file.close()

    # def _upgradeToV2(self):
    #     self._logger.info("UPGRADING TO AMARANTH V2")
    #     payload = {}
    #
    #     if "serial-number" in self.hub_yaml["canvas-hub"]:
    #         serialNumber = self.hub_yaml["canvas-hub"]["serial-number"]
    #         payload = {
    #             "hostname": serialNumber + "-canvas-hub.local/",
    #             "serialNumber": serialNumber
    #         }
    #         self._logger.info("Serial Number Found: %s" % serialNumber)
    #
    #     hostname = self._getHostname()
    #     if hostname:
    #         payload["hostname"] = hostname
    #
    #     self._logger.info(json.dumps(payload))
    #
    #     hub_id = self.hub_yaml["canvas-hub"]["hub"]["id"]
    #     url = "https://" + BASE_URL_API + "hubs/" + hub_id + "/upgrade"
    #     headers = self._getAuthorizationHeader()
    #     try:
    #         response = requests.post(url, json=payload, headers=headers)
    #         response_body = response.json()
    #         if response.get("status") >= 400:
    #             self._logger.info(response_body)
    #         else:
    #             self._saveRegistrationResponse(response_body)
    #             if not self.aws_connection and self.hub_yaml["canvas-users"]:
    #                 self._makeShadowDeviceClient()
    #     except requests.exceptions.RequestException as e:
    #         self._logger.info(e)

    def _getHostname(self):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(('10.255.255.255', 1))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except:
            self._logger.info("Unable to get hostname")
            return None

    def _updateHostname(self, new_hostname):
        self._logger.info("Updating Hostname")
        hub_id = self.hub_yaml["canvas-hub"]["id"]
        url = "https://" + BASE_URL_API + "hubs/" + hub_id
        headers = self._getAuthorizationHeader()
        payload = {"hostname": new_hostname}
        try:
            response = requests.post(url, json=payload, headers=headers)
            response_body = response.json()
            if response.status_code >= 400:
                self._logger.info(response_body)
            else:
                if new_hostname:
                    self._logger.info("Hostname updated: %s" % new_hostname)
                    self.hub_yaml["canvas-hub"]["hostname"] = new_hostname
                    self._updateYAMLInfo()
                else:
                    self._logger.info("Deleting hostname")
                    del self.hub_yaml["canvas-hub"]["hostname"]
        except requests.exceptions.RequestException as e:
            self._logger.info(e)

    # def _makeShadowDeviceClient(self):
    #     self._logger.info("Connecting Hub to CANVAS...")
    #     self.myShadow = Shadow.Shadow(self)
    #     self.myShadow.connect()

    ##############
    # PUBLIC
    ##############

    # 1. SERVER STARTUP FUNCTIONS
    def checkForRuamelVersion(self):
        for path in constants.PROBLEMATIC_YAML_FILES_PATHS:
            if os.path.exists(path):
                self._logger.info("Deleting file/directory")
                call(["rm -rf %s" % path], shell=True)

    def checkFor0cf0(self):
        if (
            os.path.isdir("/home/pi/.mosaicdata/turquoise/") and
            "hub" in self.hub_yaml["canvas-hub"] and
            self.hub_yaml["canvas-hub"]["hub"]["name"] == constants.PROBLEMATIC_HUB_VALUES["name"] and
            self.hub_yaml["canvas-hub"]["hub"]["id"] == constants.PROBLEMATIC_HUB_VALUES["id"] and
            self.hub_yaml["canvas-hub"]["token"] == constants.PROBLEMATIC_HUB_VALUES["token"]
        ):
            self._logger.info("0cf0 found.")
            del self.hub_yaml["canvas-hub"]["hub"]
            del self.hub_yaml["canvas-hub"]["token"]
            self._updateYAMLInfo()

    def checkIfRootCertExists(self):
        root_ca_path = os.path.expanduser('~') + "/.mosaicdata/root-ca.crt"
        if not os.path.isfile(root_ca_path):
            self._logger.info("DOWNLOADING ROOT-CA CERT")
            try:
                response = requests.get(constants.ROOT_CA_CERTIFICATE)
                self._writeFile(root_ca_path, response.content.decode())
                self._logger.info("ROOT-CA DOWNLOADED")
            except requests.exceptions.RequestException as e:
                self._logger.info(e)
        else:
            self._logger.info("ROOT-CA ALREADY THERE")

    def checkForRegistrationAndVersion(self):
        if self.hub_yaml["canvas-hub"]:
            if "version" in self.hub_yaml["canvas-hub"] and self.hub_yaml["canvas-hub"]["version"] == 3:
                self._logger.info("HUB version is 3 --- NO UPGRADE NEEDED")
                # todo: check if certs exist
                self.device_registered = True
                # todo: update hostname
                # todo: get registered user

            if not "version" in self.hub_yaml["canvas-hub"] or \
                    ("version" in self.hub_yaml["canvas-hub"] and
                     self.hub_yaml["canvas-hub"]["version"] == 2):
                self._logger.info("HUB version outdated --- NOW UPGRADING TO V3")
                self.hub_yaml = constants.DEFAULT_YAML
        else:
            self.hub_yaml = constants.DEFAULT_YAML

        if not self.device_registered:
            self._logger.info("HUB not registered as device yet. Registering...")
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

    # 2. UI FUNCTIONS
    # def getRegisteredUsers(self):
    #     hub_id = self.hub_yaml["canvas-hub"]["id"]
    #     url = "https://" + BASE_URL_API + "hubs/" + hub_id + "/users"
    #     headers = self._getAuthorizationHeader()
    #     try:
    #         response = requests.get(url, headers=headers)
    #         response_body = response.json()
    #         if "users" in response_body:
    #             self._logger.info("Got list of registered users.")
    #             users = response_body["users"]
    #             updated_users = {}
    #             for user in users:
    #                 updated_users[user["id"]] = user
    #             self.hub_yaml["canvas-users"] = updated_users
    #             self._updateYAMLInfo()
    #             # if there are no linked users, disconnect shadow client
    #             if not self.hub_yaml["canvas-users"] and self.aws_connection:
    #                 self.myShadow.disconnect()
    #         else:
    #             self._logger.info("Could not get updated list of registered users.")
    #         self._updateUsersOnUI()
    #     except requests.exceptions.RequestException as e:
    #         self._logger.info(e)
    #
    # def checkAWSConnection(self):
    #     if self.aws_connection:
    #         self.updateUI({"command": "AWS", "data": True})
    #     else:
    #         reason = "server" if self.hub_yaml["canvas-users"] else "account"
    #         self.updateUI({"command": "AWS", "data": False, "reason": reason})

    # 3. USER FUNCTIONS
    def addUser(self, loginInfo):
        if self.device_registered:
            linked = self.checkLinkedAccount()
            if not linked:
                print('device is registered and not linked')
                self.getActivationCode()
        else:
            self.updateUI({"command": "hubNotRegistered"})
            raise Exception(constants.HUB_NOT_REGISTERED)

    def downloadPrintFiles(self, data):
        project_id = data["projectId"]
        url = "https://slice." + BASE_URL_API + "projects/" + project_id + "/download"
        headers = self._getAuthorizationHeader()
        filename = data["filename"]
        try:
            self._logger.info("Starting CANVAS download")
            response = requests.get(url, headers=headers, stream=True)
            downloaded_file = self._streamFileProgress(response, filename, project_id)
            self._extractZipfile(downloaded_file, project_id)
        except requests.exceptions.RequestException as e:
            self._logger.info(e)

    def changeImportantUpdateSettings(self, condition):
        self._logger.info("Changing Important Update Settings")
        self._settings.set(["importantUpdate"], condition, force=True)
        self._logger.info(self._settings.get(["importantUpdate"]))

    # 4. HELPER FUNCTIONS
    # def removeUserFromYAML(self, user_id):
    #     username = self.hub_yaml["canvas-users"][user_id]["username"]
    #     del self.hub_yaml["canvas-users"][user_id]
    #     self._updateYAMLInfo()
    #     self._updateUsersOnUI()
    #     self.updateUI({"command": "UserDeleted", "data": username})

    def updateUI(self, data, displayLog=True):
        if displayLog:
            self._logger.info("Sending UIUpdate from Canvas Plugin")
        self._plugin_manager.send_plugin_message(self._identifier, data)

    def checkLinkedAccount(self):
        if "linkedAccountId" in self.hub_yaml["canvas-hub"]["device"]:
            return True
        else:
            return False

    def getActivationCode(self):
        self._logger.info('getting activation code')
        if not self.accessTokenValid():
            self.hub_yaml["canvas-hub"]["accessToken"] = self.getNewAccessToken()
        url = "https://" + BASE_URL_API + "devices/" + self.hub_yaml["canvas-hub"]["device"]["id"] + \
              "/activation-code"
        access_token = self.hub_yaml["canvas-hub"]["accessToken"]
        headers = {"Authorization": "Bearer %s" % access_token}
        try:
            response = requests.get(url, headers=headers)
            self._logger.info('response: ' + str(response))
            response_body = response.json()
            if response.status_code >= 400:
                self._logger.info('Error getting response: ', response_body)
            else:
                self.updateUI({"command": "newActivationCode", "data": response_body["activationCode"]})

        except requests.exceptions.RequestException as e:
            raise Exception(e)
        except jwt.ExpiredSignature:
            self._logger.info("Invalid Token")

    def getNewAccessToken(self):
        self._logger.info('getting new access token')
        url = "https://" + BASE_URL_API + "devices/" + self.hub_yaml["canvas-hub"]["device"]["id"] + "/token"
        payload = {"token": self.hub_yaml["canvas-hub"]["refreshToken"]}
        try:
            response = requests.post(url, json=payload)
            response_body = response.json()
            self._logger.info('response: ' + str(response))
            self._logger.info('response_body: ' + str(response_body))
            if not response.status_code >= 400:
                return response_body['accessToken']
        except requests.exceptions.RequestException as e:
            raise Exception(e)

    def accessTokenValid(self):
        self._logger.info('accessTokenValid')
        public_string = "b" + self._readFile(self.public_path)

        # header, claims = jwt.verify_jwt(self.hub_yaml["canvas-hub"]["accessToken"], public_string, ['RS256'])

        # print('Headers: ' + str(header))
        # print('claims: ' + str(claims))
        # decoded_jwt = jwt.decode(self.hub_yaml["canvas-hub"]["accessToken"], public_string,
        #                          options={"verify_signature": False})
        #
        # return True if ('exp' in decoded_jwt and decoded_jwt['exp'] > int(time.time())) else False
        return False


