class PaletteComm:
    def __init__(self, plugin):
        self._plugin_manager = plugin._plugin_manager
        self._register_message_receiver()
        self.plugin = plugin

    def _register_message_receiver(self):
        self._plugin_manager.register_message_receiver(self._on_message)

    def _on_message(self, plugin, data, permissions=None):
        if plugin == 'palette2':
            if data == 'palette 2 connected':
                self.plugin.canvas.mqtt.mqttRouter.palette_connected = True
            elif data == 'palette 2 disconnected':
                self.plugin.canvas.mqtt.mqttRouter.palette_connected = False
        pass

    def send_message(self, data):
        print('canvas: sending message to palette')
        self._plugin_manager.send_plugin_message(plugin="canvas-plugin", data=data)
        pass
