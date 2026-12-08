import logging
import logging.handlers
import os
import threading
from typing import Literal, overload

from . import logger_config

# set TZ for timestamp
os.environ["TZ"] = "UTC"

# log rotation
rotateLog = False

# logger map
loggerMap: dict[str, logging.Logger] = {}
loggerMapLock = threading.Lock()


# wrapper to avoid duplication of loggers with the same name
@overload
def getLoggerWrapper(logger_name: str, checkNew: Literal[False] = False) -> logging.Logger: ...


@overload
def getLoggerWrapper(logger_name: str, checkNew: Literal[True]) -> tuple[logging.Logger, bool]: ...


def getLoggerWrapper(logger_name: str, checkNew: bool = False) -> logging.Logger | tuple[logging.Logger, bool]:
    loggerMapLock.acquire()
    global loggerMap
    new_flag = False
    if logger_name not in loggerMap:
        loggerMap[logger_name] = logging.getLogger(logger_name)
        new_flag = True
    loggerMapLock.release()
    if checkNew:
        return loggerMap[logger_name], new_flag

    return loggerMap[logger_name]


# log level
logLevel = logging.DEBUG
if "log_level" in logger_config.daemon:
    if logger_config.daemon["log_level"] in ["CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG", "NOTSET"]:
        logLevel = getattr(logging, logger_config.daemon["log_level"])
# setup logger
_rootlog = getLoggerWrapper("")
_rootlog.setLevel(logLevel)
_pandalog = getLoggerWrapper("panda")
_pandalog.setLevel(logLevel)
_weblog = getLoggerWrapper("panda.mon")
_formatter = logging.Formatter("%(asctime)s %(name)-12s: %(levelname)-8s %(message)s")

# panda.mon writes to <logdir>/panda.log, which filebeat reads, so its line format has to stay
# as it is. The check stops a second import of this module under another name from adding
# another handler, which would write every line twice
if not _weblog.handlers:
    tmp_file_path = os.path.join(logger_config.daemon["logdir"], "panda.log")
    _txth = logging.FileHandler(tmp_file_path, encoding="utf-8")
    _txth.setLevel(logging.DEBUG)
    _txth.setFormatter(_formatter)
    _weblog.addHandler(_txth)
    try:
        # panda.log is owned by root if daemon is launched first
        os.chmod(tmp_file_path, 0o666)
    except Exception:
        pass


class PandaLogger:
    """
    Factory of file loggers for PanDA.

    getLogger(name) returns the logger panda.log.<name>, which writes to
    <logdir>/panda-<name>.log with the rotation policy set in the logger
    section of panda_common.cfg.

    getHttpLogger(name) returns the logger panda.mon.<name>, or panda.mon itself
    when name is None, which writes to the shared <logdir>/panda.log.
    """

    def getLogger(self, log_name: str, log_level: str | None = None) -> logging.Logger:
        # every branch below makes a FileHandler of some kind
        txt_handler: logging.FileHandler
        log_h, new_log_flag = getLoggerWrapper("panda.log.%s" % log_name, True)
        if not new_log_flag:
            return log_h
        log_h.propagate = False
        tmp_attr = "rotating_policy"

        if tmp_attr in logger_config.daemon and logger_config.daemon[tmp_attr] == "time":
            # interval
            tmp_attr = "rotating_interval"
            if tmp_attr in logger_config.daemon:
                rotating_interval = int(logger_config.daemon[tmp_attr])
            else:
                rotating_interval = 24
            # backup count
            tmp_attr = "rotating_backup_count"
            if tmp_attr in logger_config.daemon:
                backup_count = int(logger_config.daemon[tmp_attr])
            else:
                backup_count = 1
            # handler with timed rotating
            txt_handler = logging.handlers.TimedRotatingFileHandler(
                "%s/panda-%s.log" % (logger_config.daemon["logdir"], log_name), when="h", interval=rotating_interval, backupCount=backup_count, utc=True
            )
            if new_log_flag and rotateLog:
                txt_handler.doRollover()

        elif tmp_attr in logger_config.daemon and logger_config.daemon[tmp_attr] == "size":
            # max bytes
            tmp_attr = "rotating_max_size"
            if tmp_attr in logger_config.daemon:
                max_size = int(logger_config.daemon[tmp_attr])
            else:
                max_size = 1024
            max_size *= 1024 * 1024
            # backup count
            tmp_attr = "rotating_backup_count"
            if tmp_attr in logger_config.daemon:
                backup_count = int(logger_config.daemon[tmp_attr])
            else:
                backup_count = 1
            # handler with rotating based on size
            txt_handler = logging.handlers.RotatingFileHandler(
                "%s/panda-%s.log" % (logger_config.daemon["logdir"], log_name), maxBytes=max_size, backupCount=backup_count
            )
            if new_log_flag and rotateLog:
                txt_handler.doRollover()
        else:
            txt_handler = logging.FileHandler("%s/panda-%s.log" % (logger_config.daemon["logdir"], log_name), encoding="utf-8")
        if log_level is not None and log_level in ["CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG", "NOTSET"]:
            level = getattr(logging, log_level)
            if new_log_flag:
                log_h.setLevel(level)
        else:
            level = logging.DEBUG
        txt_handler.setLevel(level)
        txt_handler.setFormatter(_formatter)
        log_h.addHandler(txt_handler)
        return log_h

    # The records used to go to an HTTP logger as well; that is gone, and they now go only to
    # <logdir>/panda.log. The name stays so that callers do not have to change
    def getHttpLogger(self, log_name: str | None = None) -> logging.Logger:
        if log_name is None:
            return _weblog
        return getLoggerWrapper("%s.%s" % (_weblog.name, log_name))

    # rollover
    @staticmethod
    def doRollOver() -> None:
        global rotateLog
        rotateLog = True
