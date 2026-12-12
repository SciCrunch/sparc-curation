import os
import re
import sys
import copy
import base64
import logging
import warnings
from uuid import UUID
import idlib
from idlib.utils import log as _ilog
from augpathlib.utils import log as _alog
from pyontutils.utils_fast import (
    makeSimpleLogger,
    python_identifier,  # FIXME update imports
    TZLOCAL,
    utcnowtz,
    isoformat,
    isoformat_safe,
    timeformat_friendly)
from . import exceptions as exc
from .config import auth

_find_command = 'gfind' if sys.platform == 'darwin' else 'find'

log = makeSimpleLogger('sparcur')
logd = log.getChild('data')
loge = log.getChild('export')

# set augpathlib log format to pyontutils (also sets all child logs)
_alog.removeHandler(_alog.handlers[0])
_alog.addHandler(log.handlers[0])
# idlib logs TODO move to pyontutils probably?
_ilog.removeHandler(_alog.handlers[0])
_ilog.addHandler(log.handlers[0])

# silence known warnings on pypy3
if hasattr(sys, 'pypy_version_info'):
    warnings.filterwarnings('ignore', module='.+protobuf.+')


def debug_requests():
    import requests
    import logging
    import http.client
    root_log = logging.getLogger()
    root_log.addHandler(log.handlers[0])
    root_log.setLevel(logging.DEBUG)
    requests_log = logging.getLogger('requests.packages.urllib3')
    requests_log.addHandler(log.handlers[0])
    requests_log.setLevel(logging.DEBUG)
    requests_log.propagate = True
    httpclient_log = logging.getLogger('http.client')
    httpclient_log.addHandler(log.handlers[0])
    httpclient_log.setLevel(logging.DEBUG)
    httpclient_log.propagate = True

    def patch_log(*args):
        httpclient_log.log(logging.DEBUG, ' '.join(args))

    http.client.print = patch_log
    http.client.HTTPConnection.debuglevel = 1


#debug_requests()


__type_registry = {None: None}
def register_type(cls, type_name):
    if type_name in __type_registry:
        if __type_registry[type_name] is cls:
            # better to do this check here than to force
            # all callers to check for themselves which
            # can fail if two separate systems try to
            # register the same type
            return

        raise ValueError(f'Cannot map {cls} to {type_name}. '
                         'Type already present! '
                         f'{type_name} -> {__type_registry[type_name]}')

    __type_registry[type_name] = cls


def register_all_types():
    # as a side effect this registers idlib streams and OntTerm
    # sigh doing anything in the top level of python :/
    import sparcur.core
    import sparcur.paths  # also a top level registration
    import sparcur.objects

    # this is not done at top level because it is quite slow
    from pysercomb.pyr import units as pyru
    [register_type(c, c.tag)
     for c in (pyru._Quant, pyru.Range, pyru.Approximately)]


class IdentityJsonType:
    """ use to register types that should not be recursed upon e.g.
        because they contain external use of type that does not align
        with our usage """

    @classmethod
    def fromJson(cls, blob):
        return blob


# FIXME issues with quantity conversion handling
register_type(None, 'less-than')
register_type(None, 'greater-than')
def fromJson(blob, *,
             # nct is a hack around the fact that external
             # data can provide a column called type and we
             # do not currently have a way to indicate that
             # fromJson should treat those subtrees specially
             _no_convert_type=False,
             _no_convert_type_transitive=False,
             _no_convert_type_keys=('subjects', 'samples')):
    def nitr(value):
        try:
            return value not in __type_registry
        except TypeError as e:
            log.critical(e)
            return False

    if isinstance(blob, dict):
        if 'type' in blob:
            t = blob['type']

            if t == 'identifier':
                type_name = blob['system']
            elif t in ('quantity', 'range'):
                type_name = t
            elif _no_convert_type or _no_convert_type_transitive:
                type_name = None
            elif nitr(t):
                breakpoint()
                # XXX FIXME should this be fatal ??? we have cases where
                # it is impossible to avoid because a user will use type
                # as a column header and then we are toast if we also want
                # to set the type of that object to convert back ... what
                # happens if we want to have subject metadata as a class?
                # do we just ... hope for the best that there are no collisions
                # and make collisions non-fatal ???
                msg = (f'TODO fromJson for type {t} '
                       f'currently not implemented\n{list(blob.keys())}')
                log.critical(msg)
                if False:  # set true if debugging when implementing new types
                    raise NotImplementedError(msg)
                type_name = None
            else:
                type_name = t

            cls = __type_registry[type_name]
            if cls is not None:
                return cls.fromJson(blob)

        return {k: v
                if k == 'errors' or k.endswith('_errors') else
                fromJson(v, _no_convert_type=(type(v) == list and  # dicts do not pass nct down
                                              k in _no_convert_type_keys),
                         _no_convert_type_transitive=_no_convert_type_transitive)
                for k, v in blob.items()}

    elif isinstance(blob, list):
        # lists do pass nct down because nct only applies to keys so if a key
        # refers to a list of objects of that type then a single level is passed down
        return [fromJson(_, _no_convert_type=_no_convert_type) for _ in blob]
    else:
        return blob


def path_irs(*paths_or_strings):
    """Given one or more paths pointing to sparcur export
    json yield the python internal representation."""
    # TODO support for urls
    import json
    register_all_types()

    for path_or_string in paths_or_strings:
        with open(path_or_string) as f:
            blob = json.load(f)

        yield fromJson(blob)


def path_ir(path_or_string):
    """Given a path or string return the sparcur python ir."""
    return next(path_irs(path_or_string))


def render_manifest(rows):
    # FIXME checksum cypher
    return [[filename.as_posix(),
             isoformat(timestamp),
             desc,
             ft,
             at,
             checksum.hex() if checksum else checksum,]
            for filename, timestamp, desc, ft, at, checksum in rows]


def write_manifests(*args, parents=None, parents_rows=None, suffix='.csv',
                    include_directories=False,):
    header = ('filename', 'timestamp', 'description',  # FIXME no hardcode
              'file type', 'additional types', 'checksum')
    if parents is None and parents_rows is None:
        raise TypeError('one of parents or parents_rows is required')
    elif parents and parents_rows:
        raise TypeError('at most one of parents or parents_rows is allowed')

    if parents_rows:
        parents = [p for p, r in parents_rows]

    existing = []
    for parent in parents:
        manifest = parent / f'manifest{suffix}'
        if manifest.exists():
            existing.append(manifest)

    if existing:  # TODO overwrite etc.
        # FIXME TODO relative to some reference point
        msg = f'Existing manifest files detected not writing!\n{existing}'
        raise ValueError(msg)

    if parents_rows is None:
        parents_rows = [(path, path.generate_manifest())
                        for path in parents]

    manifests_rendered = []
    if suffix in ('.csv', '.tsv'):
        import csv
        if suffix == '.csv':
            delimiter = ','
        elif suffix == '.tsv':
            delimiter = '\t'
        else:
            f'how did we manage to get here!?! {suffix}'
            raise NotImplementedError(msg)

        paths_rendered = [(path, render_manifest(manifest))
                          for path, manifest in parents_rows]
        for path, rendered in paths_rendered:
            manifest = parent / f'manifest{suffix}'
            manifests_rendered.append((manifest, rendered))
            with open(manifest, 'wt') as f:
                csv.writer(f, delimiter=delimiter, lineterminator='\n').writerows([header] + rendered)
    else:
        raise NotImplementedError(f"Don't know how to export {suffix}")

    return manifests_rendered


def expand_label_curie(rows_of_terms):
    def raise_unfetched(t):
        if not t._fetched:
            raise ValueError(f'term has not been fetched {t}')

    return [[value for term in rot for value in
             (term.label if term is not None and hasattr(term, 'label') else
              ((f'ERROR MISSING LABEL: {term.curie}', raise_unfetched(term),
                log.error(f'missing label for {term.curie}'))[0] if
               term is not None and not hasattr(term, 'label') else ''),
              term.curie if term is not None else '')]
            for rot in rows_of_terms]


def levenshteinDistance(s1, s2):
    if len(s1) > len(s2):
        s1, s2 = s2, s1

    distances = range(len(s1) + 1)
    for i2, c2 in enumerate(s2):
        distances_ = [i2+1]
        for i1, c1 in enumerate(s1):
            if c1 == c2:
                distances_.append(distances[i1])
            else:
                distances_.append(1 + min((distances[i1],
                                           distances[i1 + 1],
                                           distances_[-1])))
        distances = distances_
    return distances[-1]


def change_rcs(read_path, write_path, row_column_funs):
    """ write a csv to a new file changing specific cells
    row_column_funs: [[r, c, lambda cell: new_value] ...] """
    if read_path == write_path:
        # TODO either all into memory or tmp and mv after
        msg = 'no one likes suddenly empty files'
        raise NotImplementedError(msg)

    import csv
    rcf = {}
    for r, c, f in row_column_funs:
        if r not in rcf:
            rcf[r] = {}

        rcf[r][c] = f

    with open(read_path, 'rt') as fr, open(write_path, 'wt') as fw:
        writer = csv.writer(fw, delimiter=',', lineterminator='\n')
        for i, row in enumerate(csv.reader(fr)):
            if i in rcf:
                cf = rcf[i]
                row = [cf[j](cell) if j in cf else cell for j, cell in enumerate(row)]

            writer.writerow(row)


class GetTimeNow:
    def __init__(self):
        self._start_time = utcnowtz()
        self._start_local_tz = TZLOCAL()  # usually PST PDT

    @property
    def _start_time_local(self):
        return self._start_time.astimezone(self._start_local_tz)

    @property
    def START_TIMESTAMP(self):
        return isoformat(self._start_time)

    @property
    def START_TIMESTAMP_SAFE(self):
        return isoformat_safe(self._start_time)

    @property
    def START_TIMESTAMP_FRIENDLY(self):
        return timeformat_friendly(self._start_time)

    @property
    def START_TIMESTAMP_LOCAL(self):
        return isoformat(self._start_time_local)

    @property
    def START_TIMESTAMP_LOCAL_SAFE(self):
        return isoformat_safe(self._start_time_local)

    @property
    def START_TIMESTAMP_LOCAL_FRIENDLY(self):
        return timeformat_friendly(self._start_time_local)


class SimpleFileHandler:

    _FIRST = object()

    def __init__(self, log_file_path, *logs, mimic=_FIRST):
        self.log_file_handler = logging.FileHandler(log_file_path.as_posix())
        if mimic is self._FIRST and logs:
            self.mimic(logs[0])
        elif mimic:
            self.mimic(mimic)

        for log in logs:
            self(log)

    def __call__(self, *logs_to_handle):
        for log in logs_to_handle:
            log.addHandler(self.log_file_handler)

    def mimic(self, log):
        self.log_file_handler.setFormatter(log.handlers[0].formatter)


def silence_loggers(*logs):
    for log in logs:
        parent = log
        while parent:
            [parent.removeHandler(h) for h in parent.handlers]
            parent = parent.parent


def bind_file_handler(log_file):
    # FIXME the this does not work with joblib at the moment
    from idlib.utils import log as idlog
    from protcur.core import log as prlog
    from orthauth.utils import log as oalog
    from ontquery.utils import log as oqlog
    from augpathlib.utils import log as alog
    from pyontutils.utils import log as pylog

    sfh = SimpleFileHandler(log_file, log)
    sfh(alog, idlog, oalog, oqlog, prlog, pylog)


class _log:
    """ logging prevents nice ipython recurions error printing
        so rename this class to log when you need fake logging """
    @staticmethod
    def debug(nothing): pass
    @staticmethod
    def info(nothing): pass
    @staticmethod
    def warning(nothing): print(nothing)
    @staticmethod
    def error(nothing): pass
    @staticmethod
    def critical(nothing): pass


want_prefixes = ('TEMP', 'FMA', 'UBERON', 'PATO', 'NCBITaxon', 'ilxtr',
                 'sparc', 'BIRNLEX', 'tech', 'unit', 'ILX', 'lex',)


def is_list_or_tuple(obj):
    return isinstance(obj, list) or isinstance(obj, tuple)


def symlink_latest(dump_path, path, relative=True):
    """ relative to allow moves of the containing folder
        without breaking links """

    if relative:
        dump_path = dump_path.relative_path_from(path)

    if path.exists() or path.is_symlink():
        # when we clean up using sparcur.simple.compact if there is
        # LATEST_PARTIAL then it make become broken symlink
        if not path.is_symlink():
            raise TypeError(f'Why is {path.name} not a symlink? '
                            f'{path!r}')

        try:
            path.unlink()
        except FileNotFoundError as e:
            msg = 'weird symlink race condition !?!??!'
            log.warning(9, msg)

    path.symlink_to(dump_path)


def _transitive_(path, command, skip_first=False):
    safe_command = command + ' -print0'
    with path:
        with os.popen(safe_command) as p:
            string = p.read()

    path_strings = string.split('\x00')
    # XXXXXXXXXXXXXXXXXXX REMINDER THAT THIS IS NOT SORTED
    # https://doi.org/10.1021/acs.orglett.9b03216
    paths = [path / s for s in path_strings if s]
    if skip_first:
        paths = paths[1:]  # leave out the parent folder itself

    return paths


def transitive_paths(path, exclude_patterns=tuple()):
    """Fast list of all child directories using unix find."""
    if sys.platform == 'win32':
        # XXX assumes that rchildren already implements exclude patterns
        return list(path.rchildren)

    hrm = ' '.join(['-not -path ' + repr(pat) for pat in exclude_patterns])
    if hrm:
        hrm = ' ' + hrm
    command = f"""{_find_command} -not -path '.operations*'{hrm}"""
    # TODO failover to builtin rglob
    return _transitive_(path, command, skip_first=True)


def transitive_dirs(path):
    """Fast list of all child directories using unix find."""
    if sys.platform == 'win32':  # no findutils
        gen = os.walk(path)
        next(gen)  # drop path itself to avoid drp == Path('.')
        return [path / t[0] for t in gen]

    command = f"""{_find_command} -type d"""
    # TODO failover to builtin rglob + filter
    return _transitive_(path, command, skip_first=True)


def transitive_files(path):
    """Fast list of all child directories using unix find."""
    if sys.platform == 'win32':  # no findutils
        gen = os.walk(path)
        return [p for t in gen for f in t[2] for p in (path.__class__(t[0]) / f,) if p.is_file()]

    command = f"""{_find_command} -type f"""
    # TODO failover to builtin rglob + filter
    return _transitive_(path, command)


def unicode_truncate(string, length):
    """ Truncate unicode string to at most maximum length.
        If truncation splits a multibyte charachter then ignore
        the final truncated bytes. """
    return string.encode()[:length].decode(errors='ignore')


class ApiWrapper:
    """ Sometimes you just need one more level of indirection!
    Abstract base class to wrap Blackfynn and Pennsieve apis.
    """

    _id_class = None
    _api_class = None
    _sec_remote = None
    _dp_class = None

    @classmethod
    def _get_connection(cls, project_id):#, retry=10):
        try:
            _tok = auth.user_config.secrets(cls._sec_remote, project_id, 'key')
            _sec = auth.user_config.secrets(cls._sec_remote, project_id, 'secret')
        except KeyError as e:
            msg = (f'need record in secrets for {cls._sec_remote} '
                   f'organization {project_id}')
            raise exc.MissingSecretError(msg) from e

        return cls._api_class(api_token=_tok, api_secret=_sec)

        #except Exception as e:  # was absent dsn caching + rate limits
            #from time import sleep
            #if 0 < retry:
                # exponential falloff with the final wait being 10 seconds
                #sleep(10 ** (1 / retry))
                #cls._get_connection(project_id, retry=retry - 1)
            #else:
                #raise e

    def __init__(self, project_id, anchor=None):
        # no changing local storage prefix in the middle of things
        # if you want to do that create a new class

        if isinstance(project_id, self._id_class):
            # FIXME make the _id_class version the internal default
            project_id = project_id.id

        import requests  # SIGH
        self._requests = requests
        self.bf = self._get_connection(project_id)
        self.organization = self.bf.context
        self.project_name = self.bf.context.name
        self.root = self.organization.id
        self._project_id = project_id  # keep it around for set_state

    def __getstate__(self):
        state = self.__dict__
        if 'bf' in state:
            state.pop('bf')  # does not pickle well due to connection

        return state

    def __setstate__(self, state):
        self.__dict__.update(state)
        self.bf = self._get_connection(self._project_id)

    def create_package(self, local_path):
        pkg = self._dp_class(local_path.name, package_type='Generic')  # TODO mimetype -> package_type ...
        pcache = local_path.parent.cache
        pkg.dataset = pcache.dataset.id
        if pcache.id != pkg.dataset:
            pkg.parent = pcache.id

        # FIXME this seems to create an empty package with no files?
        # have to do aws upload first or something?
        return self.bf._api.packages.create(pkg)

    def get(self, id, attempt=1, retry_limit=3):
        try:
            return self._get(id, attempt, retry_limit)
        except self._requests.exceptions.ChunkedEncodingError:
            log.critical('pennsieve connection broken causing ChunkedEncodingError')
            return self.get(id, attempt + 1, retry_limit)

    def _get(self, id, attempt=1, retry_limit=3):
        log.log(9, 'We have gone to the network!')  # too verbose for debug
        if isinstance(id, self._id_class):
            # FIXME inver this so the id form is internal or implement
            # __str__ differently from __repr__
            id = id.id

        if id.startswith('N:dataset:'):
            try:
                thing = self.bf.get_dataset(id)  # heterogenity is fun!
            except Exception as e:
                if 'No dataset matching name or ID' in str(e):
                    # sigh no error types
                    raise exc.NoRemoteFileWithThatIdError(id) from e
                else:
                    raise e

        elif id.startswith('N:organization:'):
            if id == self.root:
                return self.organization  # FIXME staleness?
            else:
                # if we start form local storage prefix for everything then
                # this would work
                msg = 'TODO org does not match need other api keys.'
                raise Exception(msg)
        else:
            try:
                thing = self.bf.get(id)
            except self._requests.exceptions.HTTPError as e:
                resp = e.response
                if resp.status_code == 404:
                    msg = (f'{resp.status_code} {resp.reason!r} '
                           f'when fetching {resp.url}')
                    raise exc.NoRemoteFileWithThatIdError(msg) from e

                log.exception(e)
                thing = None
            except self._remotebase.UnauthorizedException as e:
                log.error(f'Unauthorized to access {id}')
                thing = None

        if thing is None:
            if attempt > retry_limit:
                msg = f'No remote object retrieved for {id}'
                raise exc.NoMetadataRetrievedError(msg)
            else:
                thing = self._get(id, attempt + 1)

        return thing

    _scan_wait_max = 60  # seconds, docs say scans are typically under a minute

    def get_file_url(self, id, file_id, dataset_id, *,
                     retry_limit=3, retry_count=0, scan_waited=0, reauthed=False):
        """ presigned download url for package id

        NOTE the old /packages/{id}/files/{file_id} endpoint now returns
        410 so we use api2 /downloads/files/url, it accepts the same token,
        it only takes a package id so file_id is used for logging only,
        dataset_id is required, the endpoint authorizes on it and there is
        no variant without it, callers must already know it because
        looking it up from the package costs a round trip per file """
        if dataset_id is None:
            raise TypeError(f'dataset_id is required to get a url for {id} {file_id}')

        from sparcur.monkey import PENNSIEVE_API2_HOST
        session = self.bf._api.session
        resp = session.post(
            f'{PENNSIEVE_API2_HOST}/downloads/files/url?dataset_id={dataset_id}',
            json={'packageId': id, 'purpose': 'download'})
        if resp.ok:
            try:
                resp_json = resp.json()
            except self._requests.exceptions.JSONDecodeError as e:
                msg = f'resp ok but json decode error?!\n{resp.text}'
                log.critical(msg)
                if retry_count >= retry_limit:
                    raise e
                else:
                    # try again
                    return self.get_file_url(
                        id, file_id, dataset_id,
                        retry_limit=retry_limit, retry_count=retry_count + 1,
                        scan_waited=scan_waited, reauthed=reauthed)

        elif resp.status_code == 404:
            msg = (f'{resp.status_code} {resp.reason!r} '
                   f'when fetching {id} {file_id}')
            raise exc.NoRemoteFileWithThatIdError(msg)
        elif resp.status_code == 401 or (resp.status_code == 403 and not reauthed):
            # ssl session expires due to extremely large number of files
            # api2 answers an expired token with 403 not 401, but 403 also
            # means no access to the dataset so only reauth once for it
            if retry_count >= retry_limit:
                resp.raise_for_status()
            else:
                # refresh the token in place, all objects share this session
                self.bf._api.authenticate(self.organization.id)
                return self.get_file_url(
                    id, file_id, dataset_id,
                    retry_limit=retry_limit, retry_count=retry_count + 1,
                    scan_waited=scan_waited, reauthed=True)
        elif resp.status_code == 409 and 'scan_pending' in resp.text:
            # newly uploaded files are not downloadable until the malware
            # scan finishes (package state UPLOADED, ~40s after upload) and
            # there is no way to skip it, wait briefly to cover e.g. a
            # pipeline run triggered by a metadata upload, after that the
            # file is not really in the dataset yet
            if scan_waited >= self._scan_wait_max:
                msg = (f'{id} {file_id} is not in {dataset_id} yet, '
                       f'scan still pending after {scan_waited}s')
                raise exc.NotUploadedToRemoteYetError(msg)

            import time
            delay = 5
            log.info(f'{id} scan pending, waiting {delay}s')
            time.sleep(delay)
            return self.get_file_url(
                id, file_id, dataset_id, retry_limit=retry_limit,
                retry_count=retry_count, scan_waited=scan_waited + delay,
                reauthed=reauthed)
        elif resp.status_code == 429:
            # download_limit_reached, retrying will not help
            msg = f'download limit reached for {id}: {resp.text}'
            log.critical(msg)
            resp.raise_for_status()
        else:
            log.error(f'{resp.status_code} {resp.text[:500]}')
            resp.raise_for_status()

        try:
            return resp_json['url']
        except KeyError as e:
            raise e


def make_bf_cache_as_classes(BaseNode, File, Collection, Dataset, Organization):

    class FakeBFLocal(ApiWrapper):
        class bf:
            """ tricksy hobbitses """
            @classmethod
            def get_dataset(cls, id):
                #import inspect
                #stack = inspect.stack(0)
                #breakpoint()
                #return CacheAsDataset(id)
                class derp:
                    """ yep, this is getting called way down inside added
                        in the extras pipeline :/ """
                    doi = None
                    status = 'FAKE STATUS ;_;'
                return derp

        def __init__(self, project_id, anchor):
            self.organization = CacheAsBFObject(anchor)  # heh
            self.project_name = anchor.name
            self.project_path = anchor.local


    class CacheAsBFObject(BaseNode):
        def __init__(self, cache):
            self.cache = cache
            self.id = cache.id
            self.cache.meta

        @property
        def name(self):
            return self.cache.name

        @property
        def parent(self):
            parent_cache = self.cache.parent #.local.parent.cache
            if parent_cache is not None:
                return self.__class__(parent_cache)

        @property
        def parents(self):
            parent = self.parent
            while parent:
                yield parent
                parent = parent.parent

        def __iter__(self):
            for c in self.cache.local.children:
                cache = c.cache
                if cache.is_dataset():
                    child = CacheAsDataset(cache)
                elif cache.is_organization():
                    child = CacheAsOrganization(cache)
                elif cache.is_dir():
                    child = CacheAsCollection(cache)
                elif cache.is_broken_symlink():
                    child = CacheAsFile(cache)

                yield child

        @property
        def members(self):
            return []


    class CacheAsFile(CacheAsBFObject, File): pass
    class CacheAsCollection(CacheAsBFObject, Collection): pass
    class CacheAsDataset(CacheAsBFObject, Dataset):
        """ yep, this is getting called way down inside added
            in the extras pipeline :/ """
        doi = None
        status = 'FAKE STATUS ;_;'
        @property
        def created_at(self): return self.cache.meta.created
        @property
        def updated_at(self): return self.cache.meta.updated
        @property
        def owner_id(self): return self.cache.meta.user_id
    class CacheAsOrganization(CacheAsBFObject, Organization): pass
    return (FakeBFLocal, CacheAsBFObject, CacheAsFile,
            CacheAsCollection, CacheAsDataset, CacheAsOrganization)


def make_bf_id_regex(top_level_domain):
    """ Generate the abstracted regex for a given
    blackfynn/pennsieve identifier scheme """

    uuid4_regex = ('([0-9a-f]{8}-'
                   '[0-9a-f]{4}-'
                   '[14][0-9a-f]{3}-'  # XXX NOTE CHANGE TO BE v1 OR v4 2023-03-27
                   '[89ab][0-9a-f]{3}-'
                   '[0-9a-f]{12})')
    types = ('package', 'collection', 'dataset', 'organization', 'user', 'team')
    _at = '|'.join(types)
    api_type_regex = (f'({_at})s')
    canonical_regex = (
        # XXX this is not implemented right now but could be
        f'^https://api.{top_level_domain}/{api_type_regex}/N:([a-z]):' + uuid4_regex + '$'
    )
    curie_regex = '([a-z]+):' + uuid4_regex
    id_regex = 'N:' + curie_regex
    paths = 'viewer', 'files', *[t + 's' for t in types]  # WHO LOVES CLASS SCOPE WHEEEE LOL PYTHON
    path_elem_regex = '([a-z]+)'

    uri_api_regex = (f'https://api.{top_level_domain}/' + path_elem_regex + '/' + id_regex + '(?:/' + path_elem_regex + '/([^/]+))?/?')
    org_pref = f'https://app.{top_level_domain}/N:([a-z]+):'
    uri_human_regex = (org_pref + uuid4_regex + '/' + path_elem_regex +
                       '(?:/' + id_regex +
                       '(?:/' + path_elem_regex +
                       '(?:/(?:' + id_regex + '|' +
                       '([^/]+)' +
                       '(?:/' + id_regex + ')?))?' +
                       ')?)?/?'
                       )
    compiled = [
        (re.compile('^' + rx + '$'), rx_type) for rx, rx_type in
        # FIXME curie_regex likely needs to support /files/123 suffix as well?
        zip((curie_regex, id_regex, uuid4_regex, uri_api_regex, uri_human_regex),
            ('curie', 'id', 'uuid', 'uri_api', 'uri_human'),)]

    return (re.compile(uuid4_regex), canonical_regex, curie_regex, id_regex,
            types, paths, path_elem_regex, uri_api_regex, org_pref,
            uri_human_regex, compiled)


class BlackfynnId(idlib.Identifier):
    """ put all static information derivable from a blackfynn id here """

    top_level_domain = 'blackfynn.io'
    (uuid4_regex, canonical_regex, curie_regex, id_regex,
     types, paths, path_elem_regex, uri_api_regex, org_pref,
     uri_human_regex, compiled) = make_bf_id_regex(top_level_domain)

    def __reduce__(self):
        return self.__class__, (self.id, self.type, self.file_id)

    @classmethod
    def fromCompact(cls, string):
        # FIXME TODO integrate this into __new__
        # and update the regex to detect and handle

        try:
            prefix, b64uuid = string.split(':')
        except Exception as e:
            breakpoint()

        uuid_in = base64.urlsafe_b64decode(b64uuid + '==')
        decuuid = UUID(uuid_in.hex())
        prefs = {
            'o': 'organization',
            'd': 'dataset',
            'c': 'collection',
            'p': 'package',
            'u': 'user',
         }

        return cls(str(decuuid), type=prefs[prefix])

    def __new__(cls, id_uri_curie_uuid, type=None, file_id=None, _type=type):
        # TODO validate structure
        # TODO binary uuid
        if isinstance(id_uri_curie_uuid, cls):
            return id_uri_curie_uuid

        for rx, match_type in cls.compiled:
            try:
                match = rx.match(id_uri_curie_uuid)
            except TypeError as e:
                raise TypeError(f'wat {_type(id_uri_curie_uuid)} {id_uri_curie_uuid!r}') from e

            #log.critical((rx, match_type, match, id_uri_curie_uuid))
            if match is not None:
                break
        else:
            msg = f'{id_uri_curie_uuid.encode()!r} matched no known pattern'
            raise idlib.exc.MalformedIdentifierError(msg)

        groups = [g for g in match.groups() if g is not None]

        if file_id is not None and not isinstance(file_id, int):
            msg = f'file_id {file_id!r} must be an integer but is a {_type(file_id)}'
            raise TypeError(msg)

        if match_type == 'uuid':
            if type is None:
                raise TypeError('A raw uuid must be acompanied by a type.')

            id_type = type
            uuid, = groups
            # FIXME this one probably should be resolved since it is composed

        elif match_type == 'uri_api' and 'files' in groups:
            *_, id_type, uuid, _, file_id_string = groups
            _file_id = int(file_id_string)
            if file_id is not None:
                assert _file_id == file_id, f'{_file_id!r} != {file_id!r}'
            else:
                file_id = _file_id

        elif match_type == 'uri_human':
            # strip trailing garbage that is not a uuid
            _mgs = groups
            while _mgs and not cls.compiled[2][0].match(_mgs[-1]):
                _mgs = _mgs[:-1]

            *_, id_type, uuid = _mgs
        else:
            # there is a bunch of garbage up front
            *_, id_type, uuid = groups

        if type is not None and type != id_type:
            raise TypeError(f'type mismatch! {type} != {id_type}')

        id = f'N:{id_type}:{uuid}'

        self = super().__new__(cls, id)
        self.id = id
        self.type = id_type
        self.uuid = uuid
        self.file_id = file_id  # XXX NOTE yes, we are putting a
        # file_id on everything because it simplifies all the checking
        # FIXME this conflicts with aug.PathMeta api where we will need
        # to unpack file_id because id and file_id are dissociated
        return self

    def __init__(self, *args, **kwargs):
        self._identifier = self.curie # XXXXXXXXXXXX FIXME this is probably going to cause issues

    def __str__(self):
        # uri_api would be a more consistent approach but there is a balance
        return self.curie # XXXXXXXXXXXX FIXME this is probably going to cause issues

    def __repr__(self):
        file_id = '' if self.file_id is None else f', file_id={self.file_id}'
        return f'{self.__class__.__name__}({self.id}{file_id})'

    def __hash__(self):
        return hash((self.__class__, self.id, self.file_id))

    def __eq__(self, other):
        return (type(self) == type(other) and
                self.id == other.id and
                self.file_id == other.file_id)  # works because None == None

    def __lt__(self, other):
        return (type(self) == type(other) and
                self.id < other.id)

    @property
    def label(self):
        return self.curie

    @property
    def curie(self):
        return self.type + ':' + self.uuid

    @property
    def uri_api(self):
        # NOTE: this cannot handle file ids
        if self.type == 'package':
            if self.file_id is None:
                endpoint = 'packages/' + self.id
            else:
                endpoint = f'packages/{self.id}/files/{self.file_id}'
        elif self.type == 'collection':
            endpoint = 'collections/' + self.id
        elif self.type == 'dataset':
            endpoint = 'datasets/' + self.id
        elif self.type == 'organization':
            endpoint = 'organizations/' + self.id
        elif self.type == 'user':
            endpoint = 'users/' + self.id
        else:
            raise NotImplementedError(f'TODO type {self.type} needs api endpoint')

        return f'https://api.{self.top_level_domain}/' + endpoint

    def uri_human(self, organization=None, dataset=None):
        if self.type == 'package':
            # FIXME file_id?
            endpoint = f'/{organization.id}/datasets/{dataset.id}/files/{self.id}/details'
        elif self.type == 'collection':
            endpoint = f'/{organization.id}/datasets/{dataset.id}/files/{self.id}'
        elif self.type == 'dataset':
            endpoint = f'/{organization.id}/datasets/{self.id}'
        elif self.type == 'organization':
            endpoint =         f'/{self.id}/datasets'
        else:
            raise NotImplementedError(f'{self.type} TODO need app endpoint')

        return f'https://app.{self.top_level_domain}' + endpoint

    def asStr(self):
        # FIXME conflict with the fact that these ids are default
        # local and unqualified, but use uuids which are unique
        #return self.uri_api
        return self.id

    def base64uuid(self):
        """ use urlsafe base64 to produce a 22 byte repr of the uuid """
        if not hasattr(self, '_sb64uuid'):
            self._sb64uuid = base64.urlsafe_b64encode(UUID(self.uuid).bytes)[:-2].decode()

        return self._sb64uuid

    def uuid_cache_path_string(self, chars, count, use_base64=False):
        """ generate a cache path with count directories of chars chars
        usually you want to tune the numbers so the combinatorics are friendly
        e.g. chars=3, count=2, use_base64=False => 16 ** 3 ** 2
        or   chars=2, count=2, use_base64=True  => 64 ** 2 ** 2

        for the regular uuid repr chars * count should be less than 8 to avoid the dash
        """

        # assert count * chars <= 8  # for raw uuid
        id = self.base64uuid() if use_base64 else self.uuid
        parents = [
            id[start:stop] for start, stop in
            zip(range(0, (chars * count + 1), chars), range(chars, (chars * count + 1), chars))]
        prefix = '/'.join(parents)
        return f'{prefix}/{id}'


class PennsieveId(BlackfynnId):
    # FIXME this isn't really a subclass but you know how bad oo
    # implementations tend to conflate type with functionality ...

    top_level_domain = 'pennsieve.io'
    (uuid4_regex, canonical_regex, curie_regex, id_regex,
     types, paths, path_elem_regex, uri_api_regex, org_pref,
     uri_human_regex, compiled) = make_bf_id_regex(top_level_domain)


class PDId(idlib.Identifier):
    # discover dataset id

    def __new__(cls, id):
        if id.startswith('N:package:'):
            return PennsieveId(id)
        else:
            return super().__new__(cls, id)

    def __init__(self, id):
        if id.startswith('N:package:'):
            pass
        else:
            self.id = id
            self.curie = f'discover.api.dataset:{self.id}'
            self.uri_api = f'https://api.pennsieve.io/discover/datasets/{self.id}'
            self._uri_human = f'https://discover.pennsieve.io/datasets/{self.id}'
            self._identifier = self.uri_api

    def uri_human(self, *args, **kwargs):
        return self._uri_human


class LocId(idlib.Identifier):

    def __init__(self, id, type):
        self.id = id
        self.type = type
        self.curie = id  # FIXME depends on how id was generated
        sysid, path = id.split(':', 1)
        if '/' not in path:
            raise TypeError(f'WHAT HAVE YOU DONE {path}')
        self.uri_api = 'file://' + path
        self._identifier = self.uri_api

    def uri_human(self, *args, **kwargs):
        return self.uri_api


def merge_template_stems(template, known_templates):
    # produce an expanded template
    if template is None:
        return

    tmpl = copy.deepcopy(template)
    try:
        stems = merge_stems(get_stems(tmpl, known_templates))
    except Exception as e:
        msg = f'error in template {template}'
        raise ValueError(msg) from e  # FIXME error type

    if 'use' in tmpl:
        tmpl['use-processed'] = tmpl.pop('use')

    tmpl['stems'] = stems
    return tmpl


def get_stems(tmpl, known_templates):
    uses = [known_templates[t] for t in tmpl['use']] if 'use' in tmpl else []
    ustems = [s for u in uses for s in get_stems(u, known_templates)]  # FIXME reconvergence and inheritance issues lurking move uses resolution outside
    _steml = [tmpl['stems']] if 'stems' in tmpl else []
    return ustems + _steml

def merge_stems(all_stems):
    out = {}
    header_types = {}
    for s in all_stems:
        for stem, v in s.items():
            if 'header' not in v:
                msg = f'missing :header spec {v!r}'
                raise KeyError(msg)

            if stem not in header_types or v['header'] != header_types[stem]:
                if stem not in header_types:
                    header_types[stem] = v['header']
                else:
                    msg = f'heterogenous header type?? {header_types[stem]} != {v["header"]}'
                    raise TypeError(msg)

            if stem not in out:
                if isinstance(v, list):
                    # avoid mutation of parent structure
                    out[stem] = [_ for _ in v]
                if isinstance(v, dict):
                    out[stem] = copy.deepcopy(v)  # this is where the deepcopy is needed to prevent :add :header duplication
                else:
                    out[stem] = v
            else:
                for key, value in v.items():
                    if key not in out[stem]:
                        if isinstance(value, list):
                            # avoid mutation of parent structure
                            out[stem][key] = [_ for _ in value]
                        if isinstance(value, dict):
                            out[stem][key] = copy.deepcopy(value)
                        else:
                            out[stem][key] = value
                    elif isinstance(out[stem][key], list):
                        out[stem][key].extend(value)
                    elif key == 'add':  # FIXME implicitly assumes dict
                        #log.debug(value)
                        for akey, avalue in value.items():
                            if akey not in out[stem][key]:
                                if isinstance(avalue, list):
                                    # avoid mutation of parent structure
                                    out[stem][key][akey] = [_ for _ in avalue]
                                if isinstance(avalue, dict):
                                    out[stem][key][akey] = copy.deepcopy(avalue)
                                else:
                                    out[stem][key][akey] = avalue
                            else:
                                if out[stem][key][akey] is None:
                                    out[stem][key][akey] = []

                                out[stem][key][akey].extend(avalue)  # FIXME implicitly assumes list
                    else:
                        # last one wins
                        out[stem][key] = copy.deepcopy(value)

    return out
