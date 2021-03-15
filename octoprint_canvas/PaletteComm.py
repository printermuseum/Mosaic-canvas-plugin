class PaletteComm:
    def __init__(self, plugin):
        self._plugin_manager = plugin._plugin_manager
        self._test()


    def _test(self):
        self._plugin_manager.register_message_receiver(self._on_message)

    def _on_message(self, plugin, data, permissions):
        pass