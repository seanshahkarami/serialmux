# serialmux

serialmux is a simple line-oriented serial <-> TCP multiplexer allowing multiple clients to read and write lines to a single serial device.

Note that this does not (and cannot) solve the problem of multiple clients coordinating on how a device is used but only safely getting well formed messages to and from the device and clients.


## Usage

```sh
# start sharing a serial device with serialmux.
# The -crlf flag ensures that \r\n line endings are sent to the serial device, which some need.
# The -debug flag logs all data exchanges between the device and any clients.
./serialmux -dev /dev/ttyUSB0 -baud 115200 -addr :10000 -crlf -debug
```

```sh
# connect to serialmux using netcat in as many terminals as you like
nc localhost 10000
```

There's an example systemd unit file in the `systemd` folder. Assuming you've installed servemux to /usr/local/bin, you can this as a service by copying `serialmux.service` to `/etc/systemd/system`, editing the flags to match your setup and then running:

```
# copy service file
cp systemd/serialmux.service /etc/systemd/system

# enable and start service
systemctl enable --now serialmux
```
