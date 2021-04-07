import octoprint.server
class PaletteComm:
    def __init__(self, plugin):
        self._plugin_manager = plugin._plugin_manager
        self._register_message_receiver()
        self.plugin = plugin

    def _register_message_receiver(self):
        version = octoprint.server.VERSION
        version = version.split('.')
        if version[1] > 3:
            self._plugin_manager.register_message_receiver(self._on_message_v1_4)
        else:
            self._plugin_manager.register_message_receiver(self._on_message)

    def _on_message_v1_4(self, plugin, data, permissions=None):
        if plugin == 'palette2':
            if 'connection' in data:
                if data['connection'] == 'palette 2 connected':
                    port = data['port']
                    port = port.split('\\')
                    port = port[-1]
                    self.plugin.canvas.mqtt.mqttRouter.palette_connected = True
                    self.plugin.canvas.mqtt.mqttRouter.palette_port = port[-1]
                elif data['connection'] == 'palette 2 disconnected':
                    self.plugin.canvas.mqtt.mqttRouter.palette_connected = False
                    self.plugin.canvas.mqtt.mqttRouter.palette_port = ''
        pass

    def _on_message(self, plugin, data):
        if plugin == 'palette2':
            if 'connection' in data:
                if data['connection'] == 'palette 2 connected':
                    port = data['port']
                    port = port.split('\\')
                    port = port[-1]
                    self.plugin.canvas.mqtt.mqttRouter.palette_connected = True
                    self.plugin.canvas.mqtt.mqttRouter.palette_port = port[-1]
                elif data['connection'] == 'palette 2 disconnected':
                    self.plugin.canvas.mqtt.mqttRouter.palette_connected = False
                    self.plugin.canvas.mqtt.mqttRouter.palette_port = ''
        pass

    def send_message(self, data):
        print('canvas: sending message to palette')
        self._plugin_manager.send_plugin_message(plugin="canvas-plugin", data=data)
        pass
