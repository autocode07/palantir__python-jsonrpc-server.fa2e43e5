# Copyright 2018 Palantir Technologies, Inc.
import logging
import uuid
import sys

from concurrent import futures
from .exceptions import JsonRpcException, JsonRpcRequestCancelled, JsonRpcInternalError, JsonRpcMethodNotFound

log = logging.getLogger(__name__)
JSONRPC_VERSION = '2.0'
CANCEL_METHOD = '$/cancelRequest'


class Endpoint(object):

    def __init__(self, dispatcher, consumer, id_generator=lambda : str(uuid
        .uuid4()), max_workers=5):
        """A JSON RPC endpoint for managing messages sent to/from the client.

        Args:
            dispatcher (dict): A dictionary of method name to handler function.
                The handler functions should return either the result or a callable that will be used to asynchronously
                compute the result.
            consumer (fn): A function that consumes JSON RPC message dicts and sends them to the client.
            id_generator (fn, optional): A function used to generate request IDs.
                Defaults to the string value of :func:`uuid.uuid4`.
            max_workers (int, optional): The number of workers in the asynchronous executor pool.
        """
        self._dispatcher = dispatcher
        self._consumer = consumer
        self._id_generator = id_generator
        self._executor = futures.ThreadPoolExecutor(max_workers=max_workers)
        self._pending_requests = {}

    def shutdown(self):
        """Shutdown the endpoint and cleanup resources."""
        self._executor.shutdown(wait=True)

    def notify(self, method, params=None):
        """Send a JSON RPC notification to the client.

         Args:
             method (str): The method name of the notification to send
             params (any): The payload of the notification
         """
        message = {
            'jsonrpc': JSONRPC_VERSION,
            'method': method
        }
        if params is not None:
            message['params'] = params
        self._consumer(message)

    def request(self, method, params=None):
        """Send a JSON RPC request to the client.

        Args:
            method (str): The method name of the message to send
            params (any): The payload of the message

        Returns:
            Future that will resolve once a response has been received
        """
        request_id = self._id_generator()
        future = futures.Future()
        
        message = {
            'jsonrpc': JSONRPC_VERSION,
            'id': request_id,
            'method': method
        }
        if params is not None:
            message['params'] = params
            
        self._pending_requests[request_id] = future
        future.add_done_callback(self._cancel_callback(request_id))
        
        self._consumer(message)
        return future

    def _cancel_callback(self, request_id):
        """Construct a cancellation callback for the given request ID."""
        def callback(future):
            if future.cancelled():
                self._pending_requests.pop(request_id, None)
                # Send cancel notification
                self.notify(CANCEL_METHOD, {'id': request_id})
        return callback

    def consume(self, message):
        """Consume a JSON RPC message from the client.

        Args:
            message (dict): The JSON RPC message sent by the client
        """
        if not isinstance(message, dict):
            return
            
        # Check if it's a response (has 'result' or 'error' and 'id')
        if 'id' in message and ('result' in message or 'error' in message):
            result = message.get('result')
            error = message.get('error')
            self._handle_response(message['id'], result=result, error=error)
        # Check if it's a request (has 'method' and 'id')
        elif 'method' in message and 'id' in message:
            method = message['method']
            params = message.get('params')
            self._handle_request(message['id'], method, params)
        # Check if it's a notification (has 'method' but no 'id')
        elif 'method' in message:
            method = message['method']
            params = message.get('params')
            self._handle_notification(method, params)

    def _handle_notification(self, method, params):
        """Handle a notification from the client."""
        if method == CANCEL_METHOD:
            if params and 'id' in params:
                self._handle_cancel_notification(params['id'])
        else:
            if method in self._dispatcher:
                handler = self._dispatcher[method]
                try:
                    self._executor.submit(self._notification_callback(method, params), handler, params)
                except Exception as e:
                    log.exception("Error handling notification %s", method)

    @staticmethod
    def _notification_callback(method, params):
        """Construct a notification callback for the given request ID."""
        def callback(handler, params):
            try:
                if callable(handler):
                    if params is not None:
                        handler(params)
                    else:
                        handler()
            except Exception as e:
                log.exception("Error in notification handler for %s", method)
        return callback

    def _handle_cancel_notification(self, msg_id):
        """Handle a cancel notification from the client."""
        future = self._pending_requests.get(msg_id)
        if future and not future.done():
            future.cancel()

    def _handle_request(self, msg_id, method, params):
        """Handle a request from the client."""
        if method not in self._dispatcher:
            error_response = {
                'jsonrpc': JSONRPC_VERSION,
                'id': msg_id,
                'error': {
                    'code': -32601,
                    'message': 'Method not found'
                }
            }
            self._consumer(error_response)
            return
            
        handler = self._dispatcher[method]
        future = self._executor.submit(self._request_callback(msg_id), handler, params)

    def _request_callback(self, request_id):
        """Construct a request callback for the given request ID."""
        def callback(handler, params):
            try:
                if params is not None:
                    result = handler(params)
                else:
                    result = handler()
                    
                # If result is callable, call it to get the actual result
                if callable(result):
                    result = result()
                    
                response = {
                    'jsonrpc': JSONRPC_VERSION,
                    'id': request_id,
                    'result': result
                }
                self._consumer(response)
            except JsonRpcException as e:
                error_response = {
                    'jsonrpc': JSONRPC_VERSION,
                    'id': request_id,
                    'error': {
                        'code': e.code,
                        'message': e.message
                    }
                }
                if hasattr(e, 'data'):
                    error_response['error']['data'] = e.data
                self._consumer(error_response)
            except Exception as e:
                log.exception("Error handling request %s", request_id)
                error_response = {
                    'jsonrpc': JSONRPC_VERSION,
                    'id': request_id,
                    'error': {
                        'code': -32603,
                        'message': 'Internal error'
                    }
                }
                self._consumer(error_response)
        return callback

    def _handle_response(self, msg_id, result=None, error=None):
        """Handle a response from the client."""
        future = self._pending_requests.pop(msg_id, None)
        if future and not future.done():
            if error:
                exception = JsonRpcException(
                    message=error.get('message', 'Unknown error'),
                    code=error.get('code', -32603)
                )
                if 'data' in error:
                    exception.data = error['data']
                future.set_exception(exception)
            else:
                future.set_result(result)
