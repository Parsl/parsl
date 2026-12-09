"""Script meant to be the initial program of a Flux instance."""

import argparse
import logging
from socket import gethostbyname, gethostname

import zmq

from parsl import curvezmq


def main():
    """Run a Flux instance to completion.

    Send the URI of the encapsulating Flux instance.
    """
    logging.basicConfig(
        level=logging.DEBUG, format="%(asctime)s [%(levelname)s] %(message)s"
    )
    parser = argparse.ArgumentParser()
    parser.add_argument("protocol", help="Protocol of the parent executor's socket")
    parser.add_argument("hostname", help="hostname of the parent executor's socket")
    parser.add_argument("port", help="Port of the parent executor's socket")
    parser.add_argument(
        "--cert-dir",
        default=None,
        help="CurveZMQ certificate directory, or 'None' to disable encryption",
    )
    args = parser.parse_args()
    cert_dir = None if args.cert_dir in (None, "None") else args.cert_dir
    context = curvezmq.ClientContext(cert_dir)
    try:
        _run(args, context)
    finally:
        context.term()


def _run(args, context):
    import flux

    with context.socket(zmq.REQ) as socket:
        socket.connect(
            args.protocol + "://" + gethostbyname(args.hostname) + ":" + args.port
        )
        # collect the encapsulating Flux instance's URI
        local_uri = flux.Flux().attr_get("local-uri")
        hostname = gethostname()
        if args.hostname == hostname:
            flux_uri = local_uri
        else:
            flux_uri = "ssh://" + gethostname() + local_uri.replace("local://", "")
        logging.debug("Flux URI is %s", flux_uri)
        socket.send(flux_uri.encode())  # send URI
        logging.debug("URI sent. Blocking for response...")
        response = socket.recv()  # wait for shutdown message
        logging.debug("Response %s received, draining flux jobs...", response)
        flux.Flux().rpc("job-manager.drain").get()
        logging.debug("Flux jobs drained, exiting.")


if __name__ == "__main__":
    main()
