#!../../bin/linux-x86_64/rbd9103App

< /epics/common/xf31id1-ioc2-netsetup.cmd
< envPaths

epicsEnvSet("ENGINEER", "J. Wlodek")
epicsEnvSet("SERIAL_PORT", "RBD_TTY")
epicsEnvSet("PORT", "RBD")
epicsEnvSet("P", "DEV:")
epicsEnvSet("R", "RBD9103:")
epicsEnvSet("PREFIX", "$(P)$(R)")

## Register all support components
dbLoadDatabase("../../dbd/rbd9103App.dbd",0,0)
rbd9103App_registerRecordDeviceDriver(pdbbase)

# Configure the serial port. Change the device path as needed.
# It is recommended to use a udev rule to create a stable symlink based on
# the device serial number, e.g. /dev/rbd9103_AQ01SPJH
# drvAsynSerialPortConfigure("$(SERIAL_PORT)", "/dev/rbd9103_AQ01SPJH", 0, 0, 0)

# # For serial options, see the `Communications and Command Reference` section
# # of the manual. This is the low-speed comms.
# asynSetOption("$(SERIAL_PORT)", 0, "baud", 57600)
# asynSetOption("$(SERIAL_PORT)", 0, "bits", 8)
# asynSetOption("$(SERIAL_PORT)", 0, "parity", "none")
# asynSetOption("$(SERIAL_PORT)", 0, "stop", 1)

# Alternatively, configure the simulator (which uses a TCP socket)
drvAsynIPPortConfigure("$(SERIAL_PORT)", "127.0.0.1:9103", 0, 0, 0)

asynOctetSetOutputEos("$(SERIAL_PORT)", 0, "\r\n")
asynOctetSetInputEos("$(SERIAL_PORT)", 0, "\r\n")


RBD9103Config("RBD", "$(SERIAL_PORT)")
# Uncomment to enable debug logging.
#asynSetTraceMask("$(PORT)", 0, 0x9)

## Load record instances
dbLoadTemplate("$(RBD_9103)/db/rbd9103.substitutions")

iocInit()
