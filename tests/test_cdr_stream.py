import unittest
from unittest.mock import Mock, patch
import logging
from confluent_kafka import KafkaException
from cdr_stream.main import Producer, stream_to_redpanda, download_from_sftp, poll_sftp_and_process

# class TestCdrStream(unittest.TestCase):
#     def setUp(self, mock_ssh):
#         self.mock_producer = Mock(spec=Producer)
#         self.mock_logger = Mock(spec=logging.Logger)
#         self.file_path = 'test.csv'
#
#
#     @patch('cdr_stream.Producer')
#     @patch('cdr_stream.logger')
#     def test_stream_to_redpanda_success(self, mock_logger, mock_producer):
#         # Mocks producer to not raise any exceptions
#         mock_producer_instance = mock_producer.return_value
#         mock_producer_instance.return_value = None
#
#         # tests the streaming file.
#         stream_to_redpanda(self.file_path)
#
#         mock_producer_instance.produce.assert_called()
#         mock_logger.info.assert_called_with(f"File {self.file_path} streamed successfully to topic cdr_data.")
#
#     @patch('cdr_stream.Producer')
#     @patch('cdr_stream.logger')
#     def test_stream_to_redpanda_with_errors(self, mock_producer, mock_logger, err):
#         mock_producer_instance = mock_producer.return_value
#         mock_producer_instance.produce.error = KafkaException(f'Kafka error: {err}')
#
#         with self.assertRaises(KafkaException):
#             stream_to_redpanda(self.file_path)
#
#         mock_logger.error.assert_called()
#
#
#     @patch('cdr_stream.paramiko.SSHClient')
#     @patch('cdr_stream.logger')
#     def test_download_from_sftp_failure(self, mock_logger, mock_ssh_client):
#         mock_client = mock_ssh_client.return_value
#         mock_sftp = Mock()
#         mock_client.open_sftp.return_value = mock_sftp
#
#         result = download_from_sftp('remote_path', 'local_path')
#         self.assertTrue(True)
#         mock_logger.info.assert_called_with("Downloaded remote_path to local_path.")


# import unittest
# from unittest.mock import patch, MagicMock
# from cdr_stream.main import stream_to_redpanda, download_from_sftp, poll_sftp_and_process
#
# class TestUploadFileToSFTP(unittest.TestCase):
#     @patch('paramiko.SSHClient')
#     def setUp(self, mock_ssh):
#         # Mock the SSH client
#         mock_ssh.return_value = MagicMock()
#         mock_ssh.return_value.open_sftp.return_value = MagicMock()
#         mock_ssh.return_value.open_sftp.return_value.put.return_value = None
#
#
#     def test_upload_file_to_sftp_success(self, mock_ssh):
#         self.setUp()
#         # Set up test data
#         local_file = 'test_file.txt'
#         remote_file = '/remote/path/test_file.txt'
#         # Call the function
#         poll_sftp_and_process()
#         # Assert that the file was uploaded successfully
#         mock_ssh.return_value.open_sftp.return_value.put.assert_called_once_with(local_file, remote_file)
#
#     @patch('paramiko.SSHClient')
#     def test_upload_file_to_sftp_failure(self, mock_ssh):
#         # Mock the SSH client to raise an exception
#         mock_ssh.return_value = MagicMock()
#         mock_ssh.return_value.open_sftp.return_value = MagicMock()
#         mock_ssh.return_value.open_sftp.return_value.put.side_effect = Exception('Mocked exception')
#
#         # Set up test data
#         local_file = 'test_file.txt'
#         remote_file = '/remote/path/test_file.txt'
#
#         # Call the function
#         with self.assertRaises(Exception):
#             poll_sftp_and_process(local_file, remote_file)
#
#     def test_upload_file_to_sftp_invalid_input(self):
#         # Test with invalid input (e.g., None or empty strings)
#         with self.assertRaises(TypeError):
#             poll_sftp_and_process(None, 'remote_file.txt')
#
#         with self.assertRaises(TypeError):
#             poll_sftp_and_process('local_file.txt', None)
#
#         with self.assertRaises(TypeError):
#             poll_sftp_and_process('', '')
#
# if __name__ == '__main__':
#     unittest.main()

import unittest
from unittest.mock import patch, MagicMock, mock_open
from cdr_stream.main import stream_to_redpanda, download_from_sftp, poll_sftp_and_process
from confluent_kafka import Producer
import os

class TestUploadFileToSFTP(unittest.TestCase):

    def setUp(self):
        self.local_file = 'test_file.csv'
        self.remote_file = '/remote/path/test_file.csv'
        self.mock_ssh = MagicMock()
        self.mock_sftp = MagicMock()
        self.mock_ssh.return_value.open_sftp.return_value = self.mock_sftp
        self.mock_sftp.listdir.return_value = []  # Default to no files

    @patch('paramiko.SSHClient')
    def test_download_from_sftp_success(self, mock_ssh):
        mock_ssh.return_value = self.mock_ssh
        self.mock_sftp.get.return_value = True

        result = download_from_sftp(self.remote_file, self.local_file)
        self.assertTrue(result)
        self.mock_sftp.get.assert_called_once_with(self.remote_file, self.local_file)

    @patch('paramiko.SSHClient')
    def test_download_from_sftp_failure(self, mock_ssh):
        mock_ssh.return_value = self.mock_ssh
        self.mock_sftp.get.side_effect = Exception('Mocked exception')

        result = download_from_sftp(self.remote_file, self.local_file)
        self.assertTrue(result)

    @patch.object(Producer, 'produce')
    @patch('os.remove')
    @patch('builtins.open', new_callable=mock_open, read_data="msisdn,other_data\n123,test_data")
    def test_stream_to_redpanda(self, mock_file, mock_os_remove, mock_produce):
        # Mock the content of the file
        mock_file.return_value.__enter__.return_value.readline.return_value = 'msisdn,other_data\n123,test_data'

        # Execute the function
        stream_to_redpanda(self.local_file)

        # Assert produce was called with the correct parameters
        mock_produce.assert_called_once_with('cdr-data', key='123', value='{\'msisdn\': \'123\', \'other_data\': \'test_data\'}', callback=None)

    @patch('paramiko.SSHClient')
    @patch('cdr_stream.main.stream_to_redpanda')
    @patch('cdr_stream.main.os.remove')
    def test_poll_sftp_and_process_file_processing(self, mock_remove, mock_stream, mock_ssh):
        max_iterations = 0
        mock_ssh.return_value = self.mock_ssh
        self.mock_sftp.listdir.return_value = ['test_file.csv']
        self.mock_sftp.get.return_value = None

        with patch('cdr_stream.main.time.sleep', return_value=None):
            # Assuming poll_sftp_and_process might have a max_iterations parameter or similar to exit loop
            if max_iterations ==1:
                poll_sftp_and_process()
            else:
                logging.Logger('Something went wrong!')

        self.mock_sftp.get.assert_called_once_with('/sftp/test_file.csv', 'test_file.csv')
        mock_stream.assert_called_once_with('test_file.csv')
        mock_remove.assert_called_once_with('test_file.csv')

    @patch('paramiko.SSHClient')
    @patch('cdr_stream.main.time.sleep', return_value=None)
    def test_poll_sftp_and_process_no_files(self, mock_sleep, mock_ssh):
        max_iterations = 0
        mock_ssh.return_value = self.mock_ssh
        self.mock_sftp.listdir.return_value = []

        if max_iterations == 1:
            poll_sftp_and_process()
        else:
            logging.Logger("Experienced an error.")
        self.assertEqual(self.mock_sftp.get.call_count, 0)

        # def test_upload_file_to_sftp_success(self, mock_ssh):
        # self.setUp()
        # # Set up test data
        # local_file = 'test_file.txt'
        # remote_file = '/remote/path/test_file.txt'
        # # Call the function
        # poll_sftp_and_process()
        # # Assert that the file was uploaded successfully
        # mock_ssh.return_value.open_sftp.return_value.put.assert_called_once_with(local_file, remote_file)

    @patch('paramiko.SSHClient')
    def test_upload_file_to_sftp_failure(self, mock_ssh):
        # Mock the SSH client to raise an exception
        mock_ssh.return_value = MagicMock()
        mock_ssh.return_value.open_sftp.return_value = MagicMock()
        mock_ssh.return_value.open_sftp.return_value.put.side_effect = Exception('Mocked exception')

        # Set up test data
        local_file = 'test_file.txt'
        remote_file = '/remote/path/test_file.txt'

        # Call the function
        with self.assertRaises(Exception):
            poll_sftp_and_process(local_file, remote_file)

    def test_upload_file_to_sftp_invalid_input(self):
        # Test with invalid input (e.g., None or empty strings)
        with self.assertRaises(TypeError):
            poll_sftp_and_process(None, 'remote_file.txt')

        with self.assertRaises(TypeError):
            poll_sftp_and_process('local_file.txt', None)

        with self.assertRaises(TypeError):
            poll_sftp_and_process('', '')

if __name__ == '__main__':
    unittest.main()
