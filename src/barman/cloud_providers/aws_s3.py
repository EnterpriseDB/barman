# -*- coding: utf-8 -*-
# © Copyright EnterpriseDB UK Limited 2018-2026
#
# This file is part of Barman.
#
# Barman is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# Barman is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with Barman.  If not, see <http://www.gnu.org/licenses/>

import base64
import json
import logging
import math
import os
import re
import shutil
from datetime import datetime
from io import RawIOBase

import botocore

from barman.clients.cloud_compression import decompress_to_file
from barman.cloud import (
    DEFAULT_DELIMITER,
    CloudInterface,
    CloudProviderError,
    CloudSnapshotInterface,
    DecompressingStreamingIO,
    ReadAheadIO,
    SnapshotMetadata,
    SnapshotsInfo,
    VolumeMetadata,
)
from barman.cloud_providers import ObjectKeyAlreadyExists
from barman.exceptions import (
    CommandException,
    FsOperationFailed,
    SnapshotBackupException,
    SnapshotInstanceNotFoundException,
)
from barman.utils import LooseVersion as Version

_logger = logging.getLogger(__name__)


try:
    # Python 3.x
    from urllib.parse import urlencode, urlparse
except ImportError:
    # Python 2.x
    from urllib import urlencode

    from urlparse import urlparse

try:
    import boto3
    from boto3.s3.transfer import TransferConfig
    from botocore.config import Config
    from botocore.exceptions import ClientError, EndpointConnectionError
except ImportError:
    raise SystemExit("Missing required python module: boto3")


class StreamingBodyIO(RawIOBase):
    """
    Wrap a boto StreamingBody in the IOBase API.
    """

    def __init__(self, body):
        self.body = body

    def readable(self):
        return True

    def read(self, n=-1):
        n = None if n < 0 else n
        return self.body.read(n)


# S3 access point ARNs (including S3 Object Lambda access points), e.g.
# arn:aws:s3:us-west-2:123456789012:accesspoint/my-access-point
# The access point name itself cannot contain "/", so the match is
# unambiguous even though the ARN as a whole contains "/" characters.
_S3_ACCESS_POINT_ARN_RE = re.compile(
    r"^arn:(aws|aws-cn|aws-us-gov).*:(s3|s3-object-lambda):[a-z\-0-9]*:"
    r"[0-9]{12}:accesspoint[/:][a-zA-Z0-9\-.]{1,63}"
)

# S3 on Outposts access point ARNs, e.g.
# arn:aws:s3-outposts:us-west-2:123456789012:outpost/op-xxx/accesspoint/name
_S3_OUTPOSTS_ACCESS_POINT_ARN_RE = re.compile(
    r"^arn:(aws|aws-cn|aws-us-gov).*:s3-outposts:[a-z\-0-9]+:"
    r"[0-9]{12}:outpost[/:][a-zA-Z0-9\-]{1,63}[/:]accesspoint[/:][a-zA-Z0-9\-]{1,63}"
)


def _is_access_point_arn(bucket_name):
    """
    Determine whether *bucket_name* is an S3 access point ARN (including an
    S3 on Outposts access point ARN), as opposed to a plain bucket name.

    :param str bucket_name: The value of :attr:`S3CloudInterface.bucket_name`
    :rtype: bool
    """
    for pattern in (_S3_OUTPOSTS_ACCESS_POINT_ARN_RE, _S3_ACCESS_POINT_ARN_RE):
        match = pattern.match(bucket_name)
        if match and match.end() == len(bucket_name):
            return True
    return False


def _parse_bucket_name_and_path(url):
    """
    Split an ``s3://`` destination URL into a bucket identifier and object
    key path.

    Access point ARNs (including S3 on Outposts access points) contain
    ``/`` characters as part of their own structure (e.g. ``outpost/op-xxx/
    accesspoint/name``), so a plain ``urlparse``-based split of the netloc
    from the path would truncate the ARN at its first ``/``. This function
    recognizes those ARNs explicitly so they are kept intact as a single
    bucket identifier, with only the trailing object key treated as the
    path.

    :param str url: Full URL of the cloud destination/source
    :rtype: tuple[str, str]
    :return: A ``(bucket_name, path)`` tuple
    :raises ValueError: if *url* is not a validly formed ``s3://`` URL
    """
    parsed_url = urlparse(url)
    if parsed_url.netloc == "" or parsed_url.scheme != "s3":
        raise ValueError("Invalid s3 URL address: %s" % url)
    # Recombine netloc and path so the ARN regexes can be matched against
    # the full remainder of the URL, regardless of where urlparse decided
    # to split it.
    remainder = parsed_url.netloc + parsed_url.path
    arn_match = _S3_OUTPOSTS_ACCESS_POINT_ARN_RE.match(
        remainder
    ) or _S3_ACCESS_POINT_ARN_RE.match(remainder)
    if arn_match:
        return arn_match.group(0), remainder[arn_match.end() :].lstrip("/")
    return parsed_url.netloc, parsed_url.path.lstrip("/")


class S3CloudInterface(CloudInterface):
    # S3 multipart upload limitations
    # http://docs.aws.amazon.com/AmazonS3/latest/API/mpUploadUploadPart.html
    MAX_CHUNKS_PER_FILE = 10000
    MIN_CHUNK_SIZE = 5 << 20

    # S3 permit a maximum of 5TB per file
    # https://docs.aws.amazon.com/AmazonS3/latest/dev/UploadingObjects.html
    # This is a hard limit, while our upload procedure can go over the specified
    # MAX_ARCHIVE_SIZE - so we set a maximum of 1TB per file
    MAX_ARCHIVE_SIZE = 1 << 40

    MAX_DELETE_BATCH_SIZE = 1000

    # The minimum size for a file to be uploaded using multipart upload in upload_fileobj
    # 100MB is the AWS recommendation for when to start considering using multipart upload
    # https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html
    MULTIPART_THRESHOLD = 104857600

    def __getstate__(self):
        state = self.__dict__.copy()
        # Remove boto3 client reference from the state as it cannot be pickled
        # in Python >= 3.8 and multiprocessing will pickle the object when the
        # worker processes are created.
        # The worker processes create their own boto3 sessions so do not need
        # the boto3 session from the parent process.
        del state["s3"]
        return state

    def __setstate__(self, state):
        self.__dict__.update(state)

    def __init__(
        self,
        url,
        encryption=None,
        jobs=2,
        profile_name=None,
        region=None,
        endpoint_url=None,
        tags=None,
        delete_batch_size=None,
        read_timeout=None,
        sse_kms_key_id=None,
        sse_customer_key=None,
        addressing_style=None,
    ):
        """
        Create a new S3 interface given the S3 destination url and the profile
        name

        :param str url: Full URL of the cloud destination/source
        :param str|None encryption: Encryption type string
        :param int jobs: How many sub-processes to use for asynchronous
          uploading, defaults to 2.
        :param str profile_name: Amazon auth profile identifier
        :param str endpoint_url: override default endpoint detection strategy
          with this one
        :param str|None region: the AWS region to use for the S3 resource
        :param int|None delete_batch_size: the maximum number of objects to be
          deleted in a single request
        :param int|None read_timeout: the time in seconds until a timeout is
          raised when waiting to read from a connection
        :param str|None sse_kms_key_id: the AWS KMS key ID that should be used
          for encrypting uploaded data in S3
        :param str|None sse_customer_key: path to a file containing the
          customer-provided encryption key (SSE-C) to use for encrypting and
          decrypting data in S3, specified as a ``file://`` URI. The file must
          contain a base64-encoded 256-bit key.
        :param str|None addressing_style: the addressing style to use for S3
          requests. Valid values are 'auto', 'virtual', or 'path'
        """
        super(S3CloudInterface, self).__init__(
            url=url,
            jobs=jobs,
            tags=tags,
            delete_batch_size=delete_batch_size,
        )
        self.profile_name = profile_name
        self.region = region
        self.encryption = encryption
        self.endpoint_url = endpoint_url
        self.read_timeout = read_timeout
        self.sse_kms_key_id = sse_kms_key_id
        self.sse_customer_key = self._load_sse_customer_key(sse_customer_key)
        self.addressing_style = addressing_style

        # Extract information from the destination URL
        self.bucket_name, self.path = _parse_bucket_name_and_path(url)
        self.bucket_exists = None

        # initialize the config object to be used in uploads
        self.config = TransferConfig(multipart_threshold=self.MULTIPART_THRESHOLD)

        # Build a session, so we can extract the correct resource
        self._reinit_session()

    def _reinit_session(self):
        """
        Create a new session
        """
        config_kwargs = {}
        if self.read_timeout is not None:
            config_kwargs["read_timeout"] = self.read_timeout
        if self.addressing_style is not None:
            config_kwargs["s3"] = {"addressing_style": self.addressing_style}
        config = Config(**config_kwargs)

        session = boto3.Session(profile_name=self.profile_name)
        self.s3 = session.resource(
            "s3", endpoint_url=self.endpoint_url, region_name=self.region, config=config
        )

    @staticmethod
    def _load_sse_customer_key(sse_customer_key):
        """
        Resolve and decode an SSE-C customer key from a ``file://`` URI.

        :param str|None sse_customer_key: a ``file://`` URI pointing to a file
          that contains a base64-encoded 256-bit AES key, or ``None``. The file
          may be a regular file, a symlink, or a named pipe.
        :return: the decoded key as :class:`bytes`, or ``None`` if
          *sse_customer_key* is ``None``.
        :raises ValueError: if *sse_customer_key* is not a ``file://`` URI, if
          the referenced file does not exist, or if the file content is not a
          valid base64-encoded key.
        """
        if sse_customer_key is None:
            return None
        if not sse_customer_key.startswith("file://"):
            raise ValueError(
                "SSE-C customer key must be provided as a file:// URI (e.g. file:///path/to/key.b64)"
            )
        path = sse_customer_key[len("file://") :]
        if not os.path.isabs(path):
            raise ValueError("SSE-C key file path must be absolute: %s" % path)
        try:
            with open(path, "rb") as f:
                raw = f.read().strip()
        except FileNotFoundError:
            raise ValueError("SSE-C key file not found: %s" % path)
        except OSError as e:
            raise ValueError("Could not read SSE-C key file %s: %s" % (path, e))
        try:
            decoded = base64.b64decode(raw, validate=True)
        except Exception:
            raise ValueError(
                "SSE-C key file %s does not contain a valid base64-encoded key" % path
            )
        if len(decoded) != 32:
            raise ValueError(
                "SSE-C key file %s must contain a 256-bit (32-byte) key, "
                "got %d bytes" % (path, len(decoded))
            )
        return decoded

    @property
    def _extra_upload_args(self):
        """
        Return a dict containing ExtraArgs to be passed to certain boto3 calls

        Because some boto3 calls accept `ExtraArgs: {}` and others do not, we
        return a nested dict which can be expanded with `**` in the boto3 call.
        """
        additional_args = {**self._extra_sse_c_args}
        if self.encryption:
            additional_args["ServerSideEncryption"] = self.encryption
        if self.sse_kms_key_id:
            additional_args["SSEKMSKeyId"] = self.sse_kms_key_id
        return additional_args

    @property
    def _extra_sse_c_args(self):
        """
        Return a dict containing SSE-C arguments to be passed to boto3 S3 calls.

        SSE-C requires the customer key to be provided on every GET, HEAD, and
        PUT (including multipart upload parts and completion) operation.
        """
        additional_args = {}
        if self.sse_customer_key:
            additional_args["SSECustomerKey"] = self.sse_customer_key
            additional_args["SSECustomerAlgorithm"] = "AES256"
        return additional_args

    def test_connectivity(self):
        """
        Test AWS connectivity by trying to access a bucket
        """
        try:
            # We are not even interested in the existence of the bucket,
            # we just want to try if aws is reachable
            self.bucket_exists = self._check_bucket_existence()
            return True
        except Exception as exc:
            if self.is_connectivity_error(exc):
                _logger.error("Can't connect to cloud provider: %s", exc)
                return False
            raise

    def is_connectivity_error(self, exc):
        """
        Determine whether the given exception denotes a loss of connectivity
        to AWS.

        :param Exception exc: the exception to inspect
        :rtype: bool
        """
        return isinstance(exc, EndpointConnectionError)

    def _check_bucket_existence(self):
        """
        Check cloud storage for the target bucket

        :return: True if the bucket exists, False otherwise
        :rtype: bool
        """
        try:
            # Search the bucket on s3
            self.s3.meta.client.head_bucket(Bucket=self.bucket_name)
            return True
        except ClientError as exc:
            # If a client error is thrown, then check the error code.
            # If code was 404, then the bucket does not exist
            error_code = exc.response["Error"]["Code"]
            if error_code == "404":
                return False
            # Permission denied
            if error_code in ("AccessDenied", "Forbidden", "403"):
                # HeadBucket requires bucket-wide s3:ListBucket, so it may be
                # denied to credentials which are only allowed to list objects
                # under the destination prefix. Fall back to a prefix-scoped
                # listing before reporting the error
                prefix = self.path.rstrip("/") + "/" if self.path else ""
                _logger.debug(
                    "HeadBucket failed on bucket '%s' (%s), falling back to "
                    "ListObjectsV2 with prefix '%s'",
                    self.bucket_name,
                    exc,
                    prefix,
                )
                try:
                    self.s3.meta.client.list_objects_v2(
                        Bucket=self.bucket_name, Prefix=prefix, MaxKeys=1
                    )
                    return True
                except ClientError as list_exc:
                    raise CloudProviderError(
                        "Error when accessing bucket '%s' on prefix '%s': %s"
                        % (
                            self.bucket_name,
                            prefix,
                            list_exc.response["Error"]["Message"],
                        )
                    )
            # Bad request - some S3-compatible providers (e.g. IBM COS) return
            # 400 instead of 403 when credentials are invalid or misconfigured
            if error_code == "400":
                raise CloudProviderError(
                    "Bad request when accessing bucket '%s'. "
                    "This may indicate invalid or misconfigured credentials: %s"
                    % (self.bucket_name, exc.response["Error"]["Message"])
                )
            # Otherwise there is nothing else to do than re-raise the original
            # exception
            raise

    def _create_bucket(self):
        """
        Create the bucket in cloud storage

        :raises CloudProviderError: if *bucket_name* is an access point ARN.
            Access points cannot be created this way - the underlying bucket
            they front must already exist, so a missing access point is a
            configuration error rather than something Barman can fix by
            creating a bucket.
        """
        if _is_access_point_arn(self.bucket_name):
            raise CloudProviderError(
                "Cannot create bucket '%s': this looks like an S3 access "
                "point ARN rather than a plain bucket name. An access "
                "point cannot be auto-created - check that the access "
                "point name is correct and that it already exists." % self.bucket_name
            )
        # Get the current region from client.
        # Do not use session.region_name here because it may be None
        region = self.s3.meta.client.meta.region_name
        _logger.info(
            "Bucket '%s' does not exist, creating it on region '%s'",
            self.bucket_name,
            region,
        )
        create_bucket_config = {
            "ACL": "private",
        }
        # The location constraint is required during bucket creation
        # for all regions outside of us-east-1. This constraint cannot
        # be specified in us-east-1; specifying it in this region
        # results in a failure, so we will only
        # add it if we are deploying outside of us-east-1.
        # See https://github.com/boto/boto3/issues/125
        if region != "us-east-1":
            create_bucket_config["CreateBucketConfiguration"] = {
                "LocationConstraint": region,
            }
        self.s3.Bucket(self.bucket_name).create(**create_bucket_config)

    def list_bucket(self, prefix="", delimiter=DEFAULT_DELIMITER):
        """
        List bucket content in a directory manner

        :param str prefix:
        :param str delimiter:
        :return: List of objects and dirs right under the prefix
        :rtype: List[str]
        """
        if prefix.startswith(delimiter):
            prefix = prefix.lstrip(delimiter)

        paginator = self.s3.meta.client.get_paginator("list_objects_v2")
        pages = paginator.paginate(
            Bucket=self.bucket_name, Prefix=prefix, Delimiter=delimiter
        )

        for page in pages:
            # List "folders"
            keys = page.get("CommonPrefixes")
            if keys is not None:
                for k in keys:
                    yield k.get("Prefix")

            # List "files"
            objects = page.get("Contents")
            if objects is not None:
                for o in objects:
                    yield o.get("Key")

    def download_file(self, key, dest_path, decompress):
        """
        Download a file from S3

        :param str key: The S3 key to download
        :param str dest_path: Where to put the destination file
        :param str|None decompress: Compression scheme to use for decompression
        """
        # Open the remote file
        obj = self.s3.Object(self.bucket_name, key)
        remote_file = obj.get(**self._extra_sse_c_args)["Body"]

        # Write the dest file in binary mode
        with open(dest_path, "wb") as dest_file:
            # If the file is not compressed, just copy its content
            if decompress is None:
                shutil.copyfileobj(remote_file, dest_file)
                return

            decompress_to_file(remote_file, dest_file, decompress)

    def remote_open(self, key, decompressor=None):
        """
        Open a remote S3 object and returns a readable stream

        :param str key: The key identifying the object to open
        :param barman.clients.cloud_compression.ChunkedCompressor decompressor:
          A ChunkedCompressor object which will be used to decompress chunks of bytes
          as they are read from the stream
        :return: A file-like object from which the stream can be read or None if
          the key does not exist
        """
        try:
            obj = self.s3.Object(self.bucket_name, key)
            resp = StreamingBodyIO(obj.get(**self._extra_sse_c_args)["Body"])
            fileobj = ReadAheadIO(resp)
            if decompressor:
                return DecompressingStreamingIO(fileobj, decompressor)
            else:
                return fileobj
        except ClientError as exc:
            error_code = exc.response["Error"]["Code"]
            if error_code == "NoSuchKey":
                return None
            else:
                raise

    def upload_fileobj(self, fileobj, key, override_tags=None, fail_if_exists=False):
        """
        Synchronously upload the content of a file-like object to a cloud key

        :param fileobj IOBase: File-like object to upload
        :param str key: The key to identify the uploaded object
        :param List[tuple] override_tags: List of k,v tuples which should override any
          tags already defined in the cloud interface
        :param bool fail_if_exists: Whether to fail if the object already exists
        :raises ObjectKeyAlreadyExists: if the object *fail_if_exists* is ``True``  and
          the object already exists

        .. note::
            The ``upload_fileobj`` method is a high-level API call with a simpler
            interface that automatically handles multipart uploads. It is generally
            the preferred method for uploading files unless you need more control over
            the upload process, in which case you should use ``put_object`` (see
            :meth:`_put_object`).
        """
        # When avoiding overwrites, defer it to _put_object to handle it gracefully
        if fail_if_exists:
            return self._put_object(
                fileobj=fileobj,
                key=key,
                override_tags=override_tags,
                fail_if_exists=True,
            )

        extra_args = self._extra_upload_args.copy()
        tags = override_tags or self.tags
        if tags is not None:
            extra_args["Tagging"] = urlencode(tags)
        self.s3.meta.client.upload_fileobj(
            Fileobj=fileobj,
            Bucket=self.bucket_name,
            Key=key,
            ExtraArgs=extra_args,
            Config=self.config,
        )

    def check_object_existence(self, key):
        """
        Check whether an object with the specified key exists in the bucket.

        :param str key: The object key
        :return: ``True`` if the object exists, ``False`` otherwise
        """
        try:
            self.s3.meta.client.head_object(
                Bucket=self.bucket_name, Key=key, **self._extra_sse_c_args
            )
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] == "404":
                return False
            raise

    def _put_object(self, fileobj, key, override_tags=None, fail_if_exists=False):
        """
        Synchronously upload the content of a file-like object to a cloud key

        :param IOBase fileobj: File-like object to upload
        :param str key: The key to identify the uploaded object
        :param List[tuple] override_tags: List of k,v tuples which should override any
          tags already defined in the cloud interface
        :param bool fail_if_exists: Whether to fail if the object already exists
        :raises ObjectKeyAlreadyExists: if *fail_if_exists* is ``True``  and
          the object already exists

        .. note::
            The ``put_object`` method is a low-level API call. For this reason, it
            supports many more configurable options. In contrast, it does not handle
            multipart uploads automatically, and it also has a limit of 5GB per file.
            Hence, it is more useful when you need more control over the upload process.
            See :meth:`upload_fileobj` for a higher-level API that automatically handles
            multipart uploads.
        """
        extra_args = self._extra_upload_args.copy()
        tags = override_tags or self.tags
        if tags is not None:
            extra_args["Tagging"] = urlencode(tags)

        if fail_if_exists:
            # boto3 >= 1.35.2 accepts a IfNoneMatch argument that makes the request
            # fail with a PreconditionFailed error if the object already exists
            if Version(boto3.__version__) >= Version("1.35.2"):
                extra_args["IfNoneMatch"] = "*"
            else:
                # when IfNoneMatch is not available, we need to manually check for
                # object existence at the cost of an extra head-object API call
                if self.check_object_existence(key):
                    raise ObjectKeyAlreadyExists(
                        "Object %s already exists in bucket %s"
                        % (key, self.bucket_name)
                    )
        try:
            self.s3.meta.client.put_object(
                Body=fileobj,
                Bucket=self.bucket_name,
                Key=key,
                **extra_args,
            )
        except ClientError as e:
            if e.response["Error"]["Code"] == "PreconditionFailed":
                raise ObjectKeyAlreadyExists(
                    "Object %s already exists in bucket %s" % (key, self.bucket_name)
                )
            elif e.response["Error"]["Code"] == "ConditionalRequestConflict":
                # If a conflicting operation occurs during the upload, S3 returns a 409
                # ConditionalRequestConflict response. On a 409 failure, retry the upload
                # https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3/client/put_object.html
                self.s3.meta.client.put_object(
                    Body=fileobj,
                    Bucket=self.bucket_name,
                    Key=key,
                    **extra_args,
                )
            else:
                raise

    def create_multipart_upload(self, key):
        """
        Create a new multipart upload

        :param key: The key to use in the cloud service
        :return: The multipart upload handle
        :rtype: dict[str, str]
        """
        extra_args = self._extra_upload_args.copy()
        if self.tags is not None:
            extra_args["Tagging"] = urlencode(self.tags)
        return self.s3.meta.client.create_multipart_upload(
            Bucket=self.bucket_name, Key=key, **extra_args
        )

    def _upload_part(self, upload_metadata, key, body, part_number):
        """
        Upload a part into this multipart upload

        :param dict upload_metadata: The multipart upload handle
        :param str key: The key to use in the cloud service
        :param object body: A stream-like object to upload
        :param int part_number: Part number, starting from 1
        :return: The part handle
        :rtype: dict[str, None|str]
        """
        part = self.s3.meta.client.upload_part(
            Body=body,
            Bucket=self.bucket_name,
            Key=key,
            UploadId=upload_metadata["UploadId"],
            PartNumber=part_number,
            **self._extra_sse_c_args,
        )
        return {
            "PartNumber": part_number,
            "ETag": part["ETag"],
        }

    def _complete_multipart_upload(self, upload_metadata, key, parts):
        """
        Finish a certain multipart upload

        :param dict upload_metadata:  The multipart upload handle
        :param str key: The key to use in the cloud service
        :param parts: The list of parts composing the multipart upload
        """
        self.s3.meta.client.complete_multipart_upload(
            Bucket=self.bucket_name,
            Key=key,
            UploadId=upload_metadata["UploadId"],
            MultipartUpload={"Parts": parts},
            **self._extra_sse_c_args,
        )

    def _abort_multipart_upload(self, upload_metadata, key):
        """
        Abort a certain multipart upload

        :param dict upload_metadata:  The multipart upload handle
        :param str key: The key to use in the cloud service
        """
        self.s3.meta.client.abort_multipart_upload(
            Bucket=self.bucket_name, Key=key, UploadId=upload_metadata["UploadId"]
        )

    def _delete_objects_batch(self, paths, **kwargs):
        """
        Deletes multiple objects from the S3 bucket at the specified paths.

        Attempts to delete objects in batch using the `delete_objects()` API. If a
        :exc:`ClientError` with the :exc:``MissingContentMD5` code is raised (common with older or
        non-compliant object storage systems), falls back to deleting each object
        individually using `delete_object()`.

        Logs errors for any objects that fail to be deleted in bulk. Raises
        :exc:`CloudProviderError` if any bulk deletion errors occur.

        :param paths: List of object paths (keys) to delete from the S3 bucket.
        :param dict kwargs: Provider-specific keyword arguments. Supports:
            - check_locks (bool): If ``True``, check for Object Lock before deletion
            - atomic (bool): If ``True``, abort deletion if any objects are locked; if ``False``,
              skip locked objects and continue with unlocked ones
        :raises CloudProviderError: If bulk deletion fails for any object, if object lock
            checking fails, or if atomic deletion encounters a locked object
        :raises botocore.exceptions.ClientError:
            If an AWS client error occurs that is not handled by the fallback logic.
        """
        super(S3CloudInterface, self)._delete_objects_batch(paths, **kwargs)

        # Extract check_locks and atomic from kwargs
        check_locks = kwargs.get("check_locks", False)
        atomic = kwargs.get("atomic", True)

        # Filter out locked objects if check_locks is enabled
        if check_locks:
            unlocked_paths = self._filter_locked_objects(paths, atomic)
            # If all objects are locked, nothing to delete
            if not unlocked_paths:
                _logger.debug("No unlocked objects to delete")
                return
        else:
            unlocked_paths = paths

        try:
            resp = self.s3.meta.client.delete_objects(
                Bucket=self.bucket_name,
                Delete={
                    "Objects": [{"Key": path} for path in unlocked_paths],
                    "Quiet": True,
                },
            )
            if "Errors" in resp:
                for error_dict in resp["Errors"]:
                    _logger.error(
                        'Bulk deletion of object %s failed with error code: "%s", '
                        'message: "%s"'
                        % (
                            error_dict["Key"],
                            error_dict["Code"],
                            error_dict["Message"],
                        )
                    )
                raise CloudProviderError()
        except botocore.exceptions.ClientError as e:
            # Fallback for MissingContentMD5 errors: `_delete_object` deletes a single
            # object at a time using `.delete()` for the given key. This is necessary
            # because bulk delete may fail when Content-MD5 headers are missing.
            # Note: The S3 protocol returns a 'MissingContentMD5' error code in that
            # situation. Some "S3-compatible" storage systems are not fully compatible,
            # and return "InvalidRequest" instead, so we also check the message in that.
            # Note: Non-compliant S3-compatible storage may return an empty <Message/>
            # XML element, which botocore parses as None. The `or ""` guard prevents
            # AttributeError when calling .lower() on a None value.
            if (
                e.response["Error"]["Code"] == "MissingContentMD5"
                or "content-md5" in (e.response["Error"].get("Message") or "").lower()
            ):
                for path in paths:
                    self._delete_object(path)
            else:
                raise e

    def _delete_object(self, path):
        """
        Delete an object from AWS S3 and use it as a fallback method.

        Attempts to delete an object individually. If a deletion fails due to a client
        error, logs the error details and raises a :exc:`CloudProviderError`.
        Any other exceptions are also logged and re-raised as :exc:`CloudProviderError`.

        .. important::
            This method does not perform Object Lock checks. If those checks are
            required by the user, it is the responsibility of the calling method
            (e.g., :meth:`_delete_objects_batch` or :meth:`delete_under_prefix`)
            to check for Object Lock status before calling this fallback method.
            This method should only be called after such checks have been completed.

        .. note::
            This method should not be called as the "primary deletion" method. Its use
            is strictly for fallback purposes, when users are using older or
            non-compliant S3-like object storage systems.

        :param str path: S3 object key (path) to delete.
        :type path: str
        :raises CloudProviderError: If deletion of any object fails.
        """
        try:
            _logger.warning(
                "Bulk delete failed with 'MissingContentMD5'. Falling back "
                "to deleting this file individually: %s." % path
            )
            self.s3.meta.client.delete_object(
                Bucket=self.bucket_name,
                Key=path,
            )
        except botocore.exceptions.ClientError as e:
            error_code = e.response["Error"]["Code"]
            error_message = e.response["Error"]["Message"]
            _logger.error(
                "Deletion of object %s failed with error code: "
                '"%s", message: "%s"'
                % (
                    path,
                    error_code,
                    error_message,
                )
            )
            raise CloudProviderError()
        except Exception as e:
            _logger.error("Deletion of object %s failed with error: %s" % (path, e))
            raise CloudProviderError()

    def get_prefixes(self, prefix):
        """
        Return only the common prefixes under the supplied prefix.

        :param str prefix: The object key prefix under which the common prefixes
            will be found.
        :rtype: Iterator[str]
        :return: A list of unique prefixes immediately under the supplied prefix.
        """
        for wal_prefix in self.list_bucket(prefix + "/", delimiter="/"):
            if wal_prefix.endswith("/"):
                yield wal_prefix

    def delete_under_prefix(self, prefix, **kwargs):
        """
        Delete all objects under the specified prefix.

        :param str prefix: The object key prefix under which all objects should be
            deleted.
        :param dict kwargs: Provider-specific keyword arguments. Supports:
            - check_locks (bool): If True, check for Object Lock before deletion
            - atomic (bool): If True, abort deletion if any objects are locked; if False,
              skip locked objects and continue with unlocked ones
        :raises ValueError: If the prefix is empty, "/", or does not end with "/"
        :raises CloudProviderError: If object lock checking fails, if atomic deletion
            encounters a locked object, or if bulk deletion fails for any object
        """
        if len(prefix) == 0 or prefix == "/" or not prefix.endswith("/"):
            raise ValueError(
                "Deleting all objects under prefix %s is not allowed" % prefix
            )

        bucket = self.s3.Bucket(self.bucket_name)
        # First, collect all objects under the prefix
        objects_to_delete = bucket.objects.filter(Prefix=prefix)

        # Extract check_locks and atomic from kwargs
        check_locks = kwargs.get("check_locks", False)
        atomic = kwargs.get("atomic", True)

        # Filter out locked objects if check_locks is enabled
        if check_locks:
            unlocked_objects = self._filter_locked_objects(objects_to_delete, atomic)
            # If all objects are locked, nothing to delete
            if not unlocked_objects:
                _logger.debug("No unlocked objects to delete under prefix %s", prefix)
                return
        else:
            unlocked_objects = objects_to_delete

        try:
            # Use batch deletion for unlocked objects
            unlocked_keys = [obj.key for obj in unlocked_objects]

            for i in range(0, len(unlocked_keys), self.MAX_DELETE_BATCH_SIZE):
                batch_keys = unlocked_keys[i : i + self.MAX_DELETE_BATCH_SIZE]
                resp = self.s3.meta.client.delete_objects(
                    Bucket=self.bucket_name,
                    Delete={
                        "Objects": [{"Key": key} for key in batch_keys],
                        "Quiet": True,
                    },
                )
                if "Errors" in resp:
                    for error_dict in resp["Errors"]:
                        _logger.error(
                            'Deletion of object %s failed with error code: "%s", '
                            'message: "%s"'
                            % (
                                error_dict["Key"],
                                error_dict["Code"],
                                error_dict["Message"],
                            )
                        )
                    raise CloudProviderError()

        except botocore.exceptions.ClientError as e:
            # Fallback for MissingContentMD5 errors: `_delete_object` deletes a single
            # object at a time using `.delete()` for the given key. This is necessary
            # because bulk delete may fail when Content-MD5 headers are missing.
            # Note: The S3 protocol returns a 'MissingContentMD5' error code in that
            # situation. Some "S3-compatible" storage systems are not fully compatible,
            # and return "InvalidRequest" instead, so we also check the message in that.
            # Note: Non-compliant S3-compatible storage may return an empty <Message/>
            # XML element, which botocore parses as None. The `or ""` guard prevents
            # AttributeError when calling .lower() on a None value.
            if (
                e.response["Error"]["Code"] == "MissingContentMD5"
                or "content-md5" in (e.response["Error"].get("Message") or "").lower()
            ):
                for obj in unlocked_objects:
                    self._delete_object(obj.key)
            else:
                raise e

    def _check_object_lock(self, key):
        """
        Check if an S3 object has Object Lock retention or legal hold. Uses the
        head_object API to retrieve object metadata including Object Lock configuration.

        .. note::
            If the user the required privileges to fetch object lock information, this
            method will return ``(False, None)`` even if the object is actually locked.
            That occurs because ``boto3`` doesn't return the relevant headers if the
            user lacks privileges:

            * ``s3:GetObjectRetention`` is required for fetching
              ``ObjectLockRetainUntilDate``;
            * ``s3:GetObjectLegalHold`` is required for fetching
              ``ObjectLockLegalHoldStatus``.

        :param str key: The S3 object key
        :return: Tuple of (is_locked: bool, reason: str|None)
        :rtype: tuple[bool, str|None]
        :raises CloudProviderError: If access is denied when checking Object Lock status,
            or if any other error occurs during the check
        """
        try:
            response = self.s3.meta.client.head_object(
                Bucket=self.bucket_name, Key=key, **self._extra_sse_c_args
            )

            # Check for active Object Lock retention
            retain_until = response.get("ObjectLockRetainUntilDate")
            if retain_until:
                now = datetime.now(retain_until.tzinfo)
                if retain_until > now:
                    return (
                        True,
                        f"Object is locked and can't be deleted until {retain_until}",
                    )

            # Check for legal hold
            legal_hold_status = response.get("ObjectLockLegalHoldStatus")
            if legal_hold_status == "ON":
                return (
                    True,
                    "Object has a legal hold and can't be deleted until the legal hold is removed",
                )

            # No locks found
            return False, None

        except ClientError as exc:
            error_code = exc.response["Error"]["Code"]
            # Permission denied
            if error_code in ("AccessDenied", "Forbidden", "403"):
                raise CloudProviderError(
                    "Access denied when checking Object Lock for %s: %s"
                    % (key, exc.response["Error"]["Message"])
                )
            # Fail safe for any other client error
            else:
                raise CloudProviderError(
                    "Error checking Object Lock for %s: %s"
                    % (key, exc.response["Error"]["Message"])
                )

    def _filter_locked_objects(self, objects, atomic):
        """
        Filter objects based on Object Lock status.

        Checks each object for Object Lock (retention or legal hold) and returns
        only the unlocked objects. For atomic deletion,
        raises an error immediately when a locked object is encountered. For
        non-atomic deletion, logs warnings and skips locked objects.

        .. note::
            When objects is provided as a s3.objectCollection of s3.ObjectSummary
            instances, the objects is a generator and will be consumed during this
            check. Besides that, the returned list may contain several keys, which may
            increase memory usage when compared to the consumed generator. That might
            be fine though -- given we return a list of strings, memory consumption
            shouldn't be too high.

        :param objects: List of object keys (str) or s3.objectCollection of
            s3.ObjectSummary to be checked
        :param bool atomic: If ``True``, abort on first locked object; if ``False``,
            skip locked objects with warnings
        :return: List of unlocked objects in the same format as input
        :rtype: list
        :raises CloudProviderError: If atomic=``True`` and a locked object is found
        """
        _logger.debug("Checking Object Lock status of objects")

        unlocked = []
        object_number = 0

        for obj in objects:
            object_number += 1
            # Handle both string keys and s3.ObjectSummary objects with .key attribute
            key = obj if isinstance(obj, str) else obj.key

            is_locked, reason = self._check_object_lock(key)
            if is_locked:
                # For atomic deletion, fail immediately on first locked object
                if atomic:
                    _logger.error("Cannot delete locked object %s: %s", key, reason)
                    raise CloudProviderError(
                        "Deletion aborted: object %s is locked: %s" % (key, reason)
                    )
                # For non-atomic deletion, log warning and skip
                _logger.warning("Skipping locked object %s: %s", key, reason)
            else:
                _logger.debug("Object %s is not locked", key)
                unlocked.append(obj)  # Return the original object, not just the key

        _logger.debug("Filtered %d unlocked objects", len(unlocked), object_number)
        return unlocked


class AwsCloudSnapshotInterface(CloudSnapshotInterface):
    """
    Implementation of CloudSnapshotInterface for EBS snapshots as implemented in AWS
    as documented at:

        https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ebs-creating-snapshot.html
    """

    def __init__(
        self,
        profile_name=None,
        region=None,
        await_snapshots_timeout=3600,
        lock_mode=None,
        lock_duration=None,
        lock_cool_off_period=None,
        lock_expiration_date=None,
        tags=None,
    ):
        """
        Creates the client necessary for creating and managing snapshots.

        :param str profile_name: AWS auth profile identifier.
        :param str region: The AWS region in which snapshot resources are located.
        :param int await_snapshots_timeout: The maximum time in seconds to wait for
            snapshots to complete.
        :param str lock_mode: The lock mode to apply to the snapshot.
        :param int lock_duration: The duration (in days) for which the snapshot
            should be locked.
        :param int lock_cool_off_period: The cool-off period (in hours) for the snapshot.
        :param str lock_expiration_date: The expiration date for the snapshot in the format
            ``YYYY-MM-DDThh:mm:ss.sssZ``.
        :param List[Tuple[str, str]] tags: Key value pairs for tags to be applied.
        """

        self.session = boto3.Session(profile_name=profile_name)
        # If a specific region was provided then this overrides any region which may be
        # defined in the profile
        self.region = region or self.session.region_name
        self.ec2_client = self.session.client("ec2", region_name=self.region)
        self.await_snapshots_timeout = await_snapshots_timeout
        self.tags = tags
        self.lock_mode = lock_mode
        self.lock_duration = lock_duration
        self.lock_cool_off_period = lock_cool_off_period
        self.lock_expiration_date = lock_expiration_date

    def _get_waiter_config(self):
        delay = 15
        # Use ceil so that we always wait for at least the specified timeout
        max_attempts = math.ceil(self.await_snapshots_timeout / delay)
        return {
            "Delay": delay,
            # Ensure we always try waiting at least once
            "MaxAttempts": max(max_attempts, 1),
        }

    def _get_instance_metadata(self, instance_identifier):
        """
        Retrieve the boto3 describe_instances metadata for the specified instance.

        The supplied instance_identifier can be either an AWS instance ID or a name.
        If an instance ID is supplied then this function will look it up directly. If
        a name is supplied then the `tag:Name` filter will be used to query the AWS
        API for instances with the matching `Name` tag.

        :param str instance_identifier: The instance ID or name of the VM instance.
        :rtype: dict
        :return: A dict containing the describe_instances metadata for the specified
            VM instance.
        """
        # Consider all states other than `terminated` as valid instances
        allowed_states = ["pending", "running", "shutting-down", "stopping", "stopped"]
        # If the identifier looks like an instance ID then we attempt to look it up
        resp = None
        if instance_identifier.startswith("i-"):
            try:
                resp = self.ec2_client.describe_instances(
                    InstanceIds=[instance_identifier],
                    Filters=[
                        {"Name": "instance-state-name", "Values": allowed_states},
                    ],
                )
            except ClientError as exc:
                error_code = exc.response["Error"]["Code"]
                # If we have a malformed instance ID then continue and treat it
                # like a name, otherwise re-raise the original error
                if error_code != "InvalidInstanceID.Malformed":
                    raise
        # If we do not have a response then try looking up by name
        if resp is None:
            resp = self.ec2_client.describe_instances(
                Filters=[
                    {"Name": "tag:Name", "Values": [instance_identifier]},
                    {"Name": "instance-state-name", "Values": allowed_states},
                ]
            )
        # Check for non-unique reservations and instances before returning the instance
        # because tag uniqueness is not a thing
        reservations = resp["Reservations"]
        if len(reservations) == 1:
            if len(reservations[0]["Instances"]) == 1:
                return reservations[0]["Instances"][0]
            elif len(reservations[0]["Instances"]) > 1:
                raise CloudProviderError(
                    "Cannot find a unique EC2 instance matching {}".format(
                        instance_identifier
                    )
                )
        elif len(reservations) > 1:
            raise CloudProviderError(
                "Cannot find a unique EC2 reservation containing instance {}".format(
                    instance_identifier
                )
            )
        raise SnapshotInstanceNotFoundException(
            "Cannot find instance {}".format(instance_identifier)
        )

    def _has_tag(self, resource, tag_name, tag_value):
        """
        Determine whether the resource metadata contains a specified tag.

        :param dict resource: Metadata describing an AWS resource.
        :parma str tag_name: The name of the tag to be checked.
        :param str tag_value: The value of the tag to be checked.
        :rtype: bool
        :return: True if a tag with the specified name and value was found, False
            otherwise.
        """
        if "Tags" in resource:
            for tag in resource["Tags"]:
                if tag["Key"] == tag_name and tag["Value"] == tag_value:
                    return True
        return False

    def _lookup_volume(self, attached_volumes, volume_identifier):
        """
        Searches a supplied list of describe_volumes metadata for the specified volume.

        :param list[dict] attached_volumes: A list of volumes in the format provided by
            the boto3 describe_volumes function.
        :param str volume_identifier: The volume ID or name of the volume to be looked
            up.
        :rtype: dict|None
        :return: describe_volume metadata for the volume matching the supplied
            identifier.
        """
        # Check whether volume_identifier matches a VolumeId
        matching_volumes = [
            volume
            for volume in attached_volumes
            if volume["VolumeId"] == volume_identifier
        ]
        # If we do not have a match, try again but search for a matching Name tag
        if not matching_volumes:
            matching_volumes = [
                volume
                for volume in attached_volumes
                if self._has_tag(volume, "Name", volume_identifier)
            ]
        # If there is more than one matching volume then it's an error condition
        if len(matching_volumes) > 1:
            raise CloudProviderError(
                "Duplicate volumes found matching {}: {}".format(
                    volume_identifier,
                    ", ".join(v["VolumeId"] for v in matching_volumes),
                )
            )
        # If no matching volumes were found then return None - it is up to the calling
        # code to decide if this is an error
        elif len(matching_volumes) == 0:
            return None
        # Otherwise, we found exactly one matching volume and return its metadata
        else:
            return matching_volumes[0]

    def _get_requested_volumes(self, instance_metadata, disks=None):
        """
        Fetch describe_volumes metadata for disks attached to a specified VM instance.

        Queries the AWS API for metadata describing the volumes attached to the
        instance described in instance_metadata.

        If `disks` is specified then metadata is only returned for the volumes that are
        included in the list and attached to the instance. Volumes which are requested
        in the `disks` list but not attached to the instance are not included in the
        response - it is up to calling code to decide whether this is an error
        condition.

        Entries in `disks` can be either volume IDs or names. The value provided for
        each volume will be included in the response under the key `identifier`.

        If `disks` is not provided then every non-root volume attached to the instance
        will be included in the response.

        :param dict instance_metadata: A dict containing the describe_instances metadata
            for a VM instance.
        :param list[str] disks: A list of volume IDs or volume names. If specified then
            only volumes in this list which are attached to the instance described by
            instance_metadata will be included in the response.
        :rtype: list[dict[str,str|dict]]
        :return: A list of dicts containing identifiers and describe_volumes metadata
            for the requested volumes.
        """
        # Pre-fetch the describe_volumes output for all volumes attached to the instance
        attached_volumes = self.ec2_client.describe_volumes(
            Filters=[
                {
                    "Name": "attachment.instance-id",
                    "Values": [instance_metadata["InstanceId"]],
                },
            ]
        )["Volumes"]
        # If disks is None then use a list of all Ebs volumes attached to the instance
        requested_volumes = []
        if disks is None:
            disks = [
                device["Ebs"]["VolumeId"]
                for device in instance_metadata["BlockDeviceMappings"]
                if "Ebs" in device
            ]
        # For each requested volume, look it up in the describe_volumes output using
        # _lookup_volume which will handle both volume IDs and volume names
        for volume_identifier in disks:
            volume = self._lookup_volume(attached_volumes, volume_identifier)
            if volume is not None:
                attachment_metadata = None
                for attachment in volume["Attachments"]:
                    if attachment["InstanceId"] == instance_metadata["InstanceId"]:
                        attachment_metadata = attachment
                        break
                if attachment_metadata is not None:
                    # Ignore the root volume
                    if (
                        attachment_metadata["Device"]
                        == instance_metadata["RootDeviceName"]
                    ):
                        continue
                    snapshot_id = None
                    if "SnapshotId" in volume and volume["SnapshotId"] != "":
                        snapshot_id = volume["SnapshotId"]
                    requested_volumes.append(
                        {
                            "identifier": volume_identifier,
                            "attachment_metadata": attachment_metadata,
                            "source_snapshot": snapshot_id,
                        }
                    )
        return requested_volumes

    def _create_snapshot(self, backup_info, volume_name, volume_id, outpost_arn=None):
        """
        Create a snapshot of an EBS volume in AWS.

        Unlike its counterparts in AzureCloudSnapshotInterface and
        GcpCloudSnapshotInterface, this function does not wait for the snapshot to
        enter a successful completed state and instead relies on the calling code
        to perform any necessary waiting.

        :param barman.infofile.LocalBackupInfo backup_info: Backup information.
        :param str volume_name: The user-supplied identifier for the volume. Used
            when creating the snapshot name.
        :param str volume_id: The AWS volume ID. Used when calling the AWS API to
            create the snapshot.
        :param str|None outpost_arn: The ARN of the Outpost the volume is attached
            to, if any. When set, the snapshot is created locally on the Outpost
            instead of being copied back to the parent AWS Region.
        :rtype: (str, dict)
        :return: The snapshot name and the snapshot metadata returned by AWS.
        """
        snapshot_name = "%s-%s" % (
            volume_name,
            backup_info.backup_id.lower(),
        )
        _logger.info(
            "Taking snapshot '%s' of disk '%s' (%s)",
            snapshot_name,
            volume_name,
            volume_id,
        )
        tags = [
            {"Key": "Name", "Value": snapshot_name},
        ]

        if self.tags is not None:
            for key, value in self.tags:
                tags.append({"Key": key, "Value": value})

        create_snapshot_kwargs = {
            "TagSpecifications": [
                {
                    "ResourceType": "snapshot",
                    "Tags": tags,
                }
            ],
            "VolumeId": volume_id,
        }
        if outpost_arn:
            create_snapshot_kwargs["OutpostArn"] = outpost_arn

        resp = self.ec2_client.create_snapshot(**create_snapshot_kwargs)

        if resp["State"] == "error":
            raise CloudProviderError(
                "Snapshot '{}' failed: {}".format(snapshot_name, resp)
            )

        return snapshot_name, resp

    def take_snapshot_backup(self, backup_info, instance_identifier, volumes):
        """
        Take a snapshot backup for the named instance.

        Creates a snapshot for each named disk and saves the required metadata
        to backup_info.snapshots_info as an AwsSnapshotsInfo object.

        If the instance is attached to an AWS Outpost, its ``OutpostArn`` is
        passed through to each snapshot so they are created locally on the
        Outpost rather than being copied back to the parent AWS Region.

        :param barman.infofile.LocalBackupInfo backup_info: Backup information.
        :param str instance_identifier: The instance ID or name of the VM instance to
            which the disks to be backed up are attached.
        :param dict[str,barman.cloud_providers.aws_s3.AwsVolumeMetadata] volumes:
            Metadata describing the volumes to be backed up.
        """
        instance_metadata = self._get_instance_metadata(instance_identifier)
        attachment_metadata = instance_metadata["BlockDeviceMappings"]
        outpost_arn = instance_metadata.get("OutpostArn")
        if outpost_arn and self.lock_mode:
            raise SnapshotBackupException(
                "Cannot use aws_snapshot_lock_mode with instance %s: it is "
                "attached to Outpost %s, and AWS does not support locking "
                "local EBS snapshots on Outposts. Remove "
                "aws_snapshot_lock_mode, or take this backup from an "
                "instance that is not attached to an Outpost."
                % (instance_identifier, outpost_arn)
            )
        snapshots = []
        for volume_identifier, volume_metadata in volumes.items():
            attached_volumes = [
                v
                for v in attachment_metadata
                if v["Ebs"]["VolumeId"] == volume_metadata.id
            ]
            if len(attached_volumes) == 0:
                raise SnapshotBackupException(
                    "Disk %s not attached to instance %s"
                    % (volume_identifier, instance_identifier)
                )
            assert len(attached_volumes) == 1

            snapshot_name, snapshot_resp = self._create_snapshot(
                backup_info, volume_identifier, volume_metadata.id, outpost_arn
            )
            # Apply lock on snapshot if lock mode is specified
            if self.lock_mode:
                self._lock_snapshot(
                    snapshot_resp["SnapshotId"],
                    self.lock_mode,
                    self.lock_duration,
                    self.lock_cool_off_period,
                    self.lock_expiration_date,
                )

            snapshots.append(
                AwsSnapshotMetadata(
                    snapshot_id=snapshot_resp["SnapshotId"],
                    snapshot_name=snapshot_name,
                    snapshot_lock_mode=self.lock_mode,
                    device_name=attached_volumes[0]["DeviceName"],
                    mount_options=volume_metadata.mount_options,
                    mount_point=volume_metadata.mount_point,
                )
            )

        # Await completion of all snapshots using a boto3 waiter. This will call
        # `describe_snapshots` every 15 seconds until all snapshot IDs are in a
        # successful state. If the successful state is not reached after the maximum
        # number of attempts (default: 40) then a WaiterError is raised.
        snapshot_ids = [snapshot.identifier for snapshot in snapshots]
        _logger.info("Waiting for completion of snapshots: %s", ", ".join(snapshot_ids))
        waiter = self.ec2_client.get_waiter("snapshot_completed")
        waiter.wait(
            SnapshotIds=snapshot_ids,
            WaiterConfig=self._get_waiter_config(),
        )
        backup_info.snapshots_info = AwsSnapshotsInfo(
            snapshots=snapshots,
            region=self.region,
            # All snapshots will have the same OwnerId so we get it from the last
            # snapshot response.
            account_id=snapshot_resp["OwnerId"],
        )

    def _lock_snapshot(
        self,
        snapshot_id,
        lock_mode,
        lock_duration,
        lock_cool_off_period,
        lock_expiration_date,
    ):
        lock_snapshot_default_args = {"LockMode": lock_mode, "SnapshotId": snapshot_id}

        if lock_duration:
            lock_snapshot_default_args["LockDuration"] = lock_duration

        if lock_cool_off_period:
            lock_snapshot_default_args["CoolOffPeriod"] = lock_cool_off_period

        if lock_expiration_date:
            lock_snapshot_default_args["ExpirationDate"] = lock_expiration_date

        resp = self.ec2_client.lock_snapshot(**lock_snapshot_default_args)

        _output = {}
        for key, value in resp.items():
            if key != "ResponseMetadata":
                if isinstance(value, datetime):
                    value = value.isoformat()
                _output[key] = value

        _logger.info("Snapshot locked: \n%s" % json.dumps(_output, indent=4))

    def _get_snapshot_name(self, snapshot, snapshots_info):
        """
        Fetch the snapshot's ``Name`` tag, using metadata read directly from
        AWS. Check the :class:`CloudSnapshotInterface` docstring notes for
        more details.

        :param barman.cloud.SnapshotMetadata snapshot: Metadata for the
            snapshot being checked.
        :param barman.cloud.SnapshotsInfo snapshots_info: Unused -- AWS
            snapshot ids are sufficient on their own, unlike Azure's (see
            the base class docstring).
        :rtype: str|None
        :return: The snapshot's ``Name`` tag (``""`` if it has none), or
            ``None`` if the snapshot could not be found at all. A malformed
            id (``InvalidSnapshotID.Malformed``) also returns ``""``:
            corrupt input isn't the same as a legitimately missing snapshot,
            but it can never match either.
        :raises barman.cloud.CloudProviderError: If the snapshot could not be
            described for any other reason.
        """
        snapshot_id = snapshot.identifier
        try:
            resp = self.ec2_client.describe_snapshots(
                SnapshotIds=[snapshot_id], OwnerIds=["self"]
            )
        except ClientError as exc:
            error_code = exc.response["Error"]["Code"]
            if error_code == "InvalidSnapshot.NotFound":
                return None
            if error_code == "InvalidSnapshotID.Malformed":
                return ""
            raise CloudProviderError(
                "Could not verify ownership of snapshot %s: %s"
                % (snapshot_id, exc.response["Error"])
            )
        snapshots = resp.get("Snapshots", [])
        if not snapshots:
            return ""
        tags = {tag["Key"]: tag["Value"] for tag in snapshots[0].get("Tags", [])}
        return tags.get("Name", "")

    def _delete_snapshot_resource(self, snapshot, snapshots_info):
        """
        Delete the specified snapshot. Called only once
        :meth:`~barman.cloud.CloudSnapshotInterface._delete_snapshot` has
        already confirmed its ownership.

        :param barman.cloud.SnapshotMetadata snapshot: Metadata for the
            snapshot to be deleted.
        :param barman.cloud.SnapshotsInfo snapshots_info: Unused, see
            :meth:`_get_snapshot_name`.
        """
        snapshot_id = snapshot.identifier
        try:
            self.ec2_client.delete_snapshot(SnapshotId=snapshot_id)
        except ClientError as exc:
            error_code = exc.response["Error"]["Code"]
            # If the snapshot could not be found then deletion is considered successful
            # otherwise we raise a CloudProviderError
            if error_code == "InvalidSnapshot.NotFound":
                _logger.warning("Snapshot {} could not be found".format(snapshot_id))
            elif error_code == "SnapshotLocked":
                raise SystemExit(
                    "Locked snapshot: %s.\n"
                    "Before deleting a snapshot, please ensure that it is not locked "
                    "or that the lock has expired." % snapshot_id,
                )
            else:
                raise CloudProviderError(
                    "Deletion of snapshot %s failed with error code %s: %s"
                    % (snapshot_id, error_code, exc.response["Error"])
                )
        _logger.info("Snapshot %s deleted", snapshot_id)

    def get_attached_volumes(
        self, instance_identifier, disks=None, fail_on_missing=True
    ):
        """
        Returns metadata for the non-root volumes attached to this instance.

        Queries AWS for metadata relating to the volumes attached to the named instance
        and returns a dict of `VolumeMetadata` objects, keyed by volume identifier.

        The volume identifier will be either:
        - The value supplied in the disks parameter, which can be either the AWS
          assigned volume ID or a name which corresponds to a unique `Name` tag assigned
          to a volume.
        - The AWS assigned volume ID, if the disks parameter is unused.

        If the optional disks parameter is supplied then this method returns metadata
        for the disks in the supplied list only. If fail_on_missing is set to True then
        a SnapshotBackupException is raised if any of the supplied disks are not found
        to be attached to the instance.

        If the disks parameter is not supplied then this method returns a
        VolumeMetadata object for every non-root disk attached to this instance.

        :param str instance_identifier: Either an instance ID or the name of the VM
            instance to which the disks are attached.
        :param list[str]|None disks: A list containing either the volume IDs or names
            of disks backed up.
        :param bool fail_on_missing: Fail with a SnapshotBackupException if any
            specified disks are not attached to the instance.
        :rtype: dict[str, VolumeMetadata]
        :return: A dict where the key is the volume identifier and the value is the
            device path for that disk on the specified instance.
        """
        instance_metadata = self._get_instance_metadata(instance_identifier)
        requested_volumes = self._get_requested_volumes(instance_metadata, disks)

        attached_volumes = {}
        for requested_volume in requested_volumes:
            attached_volumes[requested_volume["identifier"]] = AwsVolumeMetadata(
                requested_volume["attachment_metadata"],
                virtualization_type=instance_metadata["VirtualizationType"],
                source_snapshot=requested_volume["source_snapshot"],
            )

        if disks is not None and fail_on_missing:
            unattached_volumes = []
            for disk_identifier in disks:
                if disk_identifier not in attached_volumes:
                    unattached_volumes.append(disk_identifier)
            if len(unattached_volumes) > 0:
                raise SnapshotBackupException(
                    "Disks not attached to instance {}: {}".format(
                        instance_identifier, ", ".join(unattached_volumes)
                    )
                )
        return attached_volumes

    def instance_exists(self, instance_identifier):
        """
        Determine whether the instance exists.

        :param str instance_identifier: A string identifying the VM instance to be
            checked. Can be either an instance ID or a name. If a name is provided
            it is expected to match the value of a `Name` tag for a single EC2
            instance.
        :rtype: bool
        :return: True if the named instance exists, False otherwise.
        """
        try:
            self._get_instance_metadata(instance_identifier)
        except SnapshotInstanceNotFoundException:
            return False
        return True


class AwsVolumeMetadata(VolumeMetadata):
    """
    Specialization of VolumeMetadata for AWS EBS volumes.

    This class uses the device name obtained from the AWS API together with the
    virtualization type of the VM to which it is attached in order to resolve the
    mount point and mount options for the volume.
    """

    def __init__(
        self, attachment_metadata=None, virtualization_type=None, source_snapshot=None
    ):
        """
        Creates an AwsVolumeMetadata instance using metadata obtained from the AWS API.

        :param dict attachment_metadata: An `Attachments` entry in the describe_volumes
            metadata for this volume.
        :param str virtualization_type: The type of virtualzation used by the VM to
            which this volume is attached - either "hvm" or "paravirtual".
        :param str source_snapshot: The snapshot ID of the source snapshot from which
            volume was created.
        """
        super(AwsVolumeMetadata, self).__init__()
        # The `id` property is used to store the volume ID so that we always have a
        # reference to the canonical ID of the volume. This is essential when creating
        # snapshots via the AWS API.
        self.id = None
        self._device_name = None
        self._virtualization_type = virtualization_type
        self._source_snapshot = source_snapshot
        if attachment_metadata:
            if "Device" in attachment_metadata:
                self._device_name = attachment_metadata["Device"]
            if "VolumeId" in attachment_metadata:
                self.id = attachment_metadata["VolumeId"]

    def resolve_mounted_volume(self, cmd):
        """
        Resolve the mount point and mount options using shell commands.

        Uses `findmnt` to locate the mount point and options for the volume.

        Search for the system's available EBS volume device names and IDs from the
        `/sys/block` directory in the sysfs virtual filesystem that provides
        information and configuration options for block devices on the system.

        For Nitro instances, the NVMe device name can change depending on the order
        in which the devices respond during instance boot. AWS recommends using the
        EBS volume ID and the mount point for consistent device identification.

        Other instance types do not have a volume ID associated with them. Instead,
        we identify the device from the device name or an alternative name obtained
        by renaming the device name.

        This is based on information provided by AWS about device identification and
        renaming in EC2:
        - https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/device_naming.html
        - https://docs.aws.amazon.com/ebs/latest/userguide/identify-nvme-ebs-device.html

        :param UnixLocalCommand cmd: An object which can be used to run shell commands
            on a local (or remote, via the UnixRemoteCommand subclass) instance.
        """
        if self._device_name is None:
            raise SnapshotBackupException(
                "Cannot resolve mounted volume: device name unknown"
            )

        name = self._device_name
        # Check if it is a root volume.
        if self._device_name in ("/dev/sda1", "/dev/xvda"):
            raise SnapshotBackupException(
                "'%s' is a root volume. EBS volumes envolved in the snapshot "
                "backup must be non-root." % self._device_name
            )

        # Virtualization options: "paravirtual" / "hvm".
        # HVM is more common in AWS EC2 environments so we use '/dev/xvd' as
        # "default" new prefix.
        new_prefix = "/dev/xvd"
        if self._virtualization_type == "paravirtual":
            new_prefix = "/dev/hd"

        # OS sysfs virtual filesystem blocks path.
        sys_block_path = "/sys/block"
        # Get block names from the OS sysfs virtual filesystem. These are read through
        # the command wrapper, not directly, because the volume is attached to the
        # instance the wrapper acts on, which is not this host when recovering with
        # ``--remote-ssh-command``.
        blocks = cmd.list_dir_content(sys_block_path).split()
        device_prefix = "/dev/sd"
        for block in blocks:
            device = "/dev/%s" % block
            # Check for non Nitro instances using the block name directly.
            if name == device:
                break
            # Check for non Nitro instances using a renamed version of the device name.
            # AWS renames the device names attached to an instance automatically, so we
            # must check for this possibility as well.
            if name.startswith(device_prefix):
                renamed = name.replace(device_prefix, new_prefix)
                if renamed == device:
                    name = renamed
                    break
            # Check for Nitro instances. We need to retrieve the volume id from the file
            # which can be found at the `/sys/block/{block}/device/serial` path and use
            # itto find the correct device name.
            serial_number_path = "%s/%s/device/serial" % (sys_block_path, block)
            if "nvme" in device and cmd.exists(serial_number_path):
                try:
                    serial_number = cmd.get_file_content(serial_number_path).strip()
                except FsOperationFailed as e:
                    # A device whose serial cannot be read simply cannot be matched.
                    _logger.debug(
                        "Cannot read serial number at %s: %s", serial_number_path, e
                    )
                    continue
                # ``self.id`` format: `vol-{HASH}`.
                vol_id = serial_number.replace("vol", "vol-")
                # If the volumes match, device ``name`` is found.
                if vol_id == self.id:
                    name = device
                    break
        try:
            # The NVMe device name format can vary depending on whether the EBS volume
            # was attached during or after the instance launch. NVMe device names for
            # volumes attached after instance launch include the `/dev/` prefix, while
            # NVMe device names for volumes attached during instance launch do not
            # include the `/dev/` prefix.
            for dev_name in [name, name.removeprefix("/dev/")]:
                mount_point, mount_options = cmd.findmnt(dev_name)
                if mount_point is not None:
                    self._mount_point = mount_point
                    self._mount_options = mount_options
                    return
        except CommandException as e:
            raise SnapshotBackupException(
                "Error finding mount point for device path %s: %s"
                % (self._device_name, e)
            )
        raise SnapshotBackupException(
            "Could not find device %s at any mount point" % self._device_name
        )

    @property
    def source_snapshot(self):
        """
        An identifier which can reference the snapshot via the cloud provider.

        :rtype: str
        :return: The snapshot ID
        """
        return self._source_snapshot


class AwsSnapshotMetadata(SnapshotMetadata):
    """
    Specialization of SnapshotMetadata for AWS EBS snapshots.

    Stores the device_name, snapshot_id, snapshot_name and snapshot_lock_mode in the provider-specific
    field.
    """

    _provider_fields = (
        "device_name",
        "snapshot_id",
        "snapshot_name",
        "snapshot_lock_mode",
    )

    def __init__(
        self,
        mount_options=None,
        mount_point=None,
        device_name=None,
        snapshot_id=None,
        snapshot_name=None,
        snapshot_lock_mode=None,
    ):
        """
        Constructor saves additional metadata for AWS snapshots.

        :param str mount_options: The mount options used for the source disk at the
            time of the backup.
        :param str mount_point: The mount point of the source disk at the time of
            the backup.
        :param str device_name: The device name used in the AWS API.
        :param str snapshot_id: The snapshot ID used in the AWS API.
        :param str snapshot_name: The snapshot name stored in the `Name` tag.
        :param str snapshot_lock_mode: The mode with which the snapshot has been locked
            (``governance`` or ``compliance``), if set.
        :param str project: The AWS project name.
        """
        super(AwsSnapshotMetadata, self).__init__(mount_options, mount_point)
        self.device_name = device_name
        self.snapshot_id = snapshot_id
        self.snapshot_name = snapshot_name
        self.snapshot_lock_mode = snapshot_lock_mode

    @property
    def identifier(self):
        """
        An identifier which can reference the snapshot via the cloud provider.

        :rtype: str
        :return: The snapshot ID.
        """
        return self.snapshot_id


class AwsSnapshotsInfo(SnapshotsInfo):
    """
    Represents the snapshots_info field for AWS EBS snapshots.
    """

    _provider_fields = (
        "account_id",
        "region",
    )
    _snapshot_metadata_cls = AwsSnapshotMetadata

    def __init__(self, snapshots=None, account_id=None, region=None):
        """
        Constructor saves the list of snapshots if it is provided.

        :param list[SnapshotMetadata] snapshots: A list of metadata objects for each
            snapshot.
        :param str account_id: The AWS account to which the snapshots belong, as
            reported by the `OwnerId` field in the snapshots metadata returned by AWS
            at snapshot creation time.
        :param str region: The AWS region in which snapshot resources are located.
        """
        super(AwsSnapshotsInfo, self).__init__(snapshots)
        self.provider = "aws"
        self.account_id = account_id
        self.region = region
