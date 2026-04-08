import zmq
import sys

def main():
    context = zmq.Context()

    xsub = context.socket(zmq.XSUB)
    xsub.bind("tcp://0.0.0.0:5557")

    xpub = context.socket(zmq.XPUB)
    xpub.bind("tcp://0.0.0.0:5558")

    print("[PubSub Proxy] XSUB=5557 | XPUB=5558")
    sys.stdout.flush()

    zmq.proxy(xsub, xpub)

if __name__ == "__main__":
    main()
