import cgitb
cgitb.enable(format='text')
import traceback

class CanvasErrors:
    def __init__(self, plugin):
        self._logger = plugin._logger

    def errorHandler(self, error):
        print(error)
        print(traceback.format_exc())
