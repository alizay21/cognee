"""COGX archive source: re-import an archive produced by ``cognee.export()``.

This is the restore half of backup/restore and the receiving end of
Cognee-to-Cognee instance migration.

Pass the source to ``cognee.remember(COGXArchiveSource(path))``: remember() routes
every MemorySource to ``import_memory_source``, which runs the migration gate,
stores the records in the target dataset and, for cognee-origin archives, aligns
the target's migration stamp with the archive's revision. When the archive carries
``permissions.json``, the import also restores the dataset's social layer. The ``/v1/remember`` archive
upload, which ``cognee.push()`` uses, builds this source on the receiving instance.
"""

from collections.abc import AsyncIterator
from pathlib import Path

from cognee.modules.migration.cogx import (
    COGXRecord,
    read_archive,
    read_manifest,
    read_social_layer,
)
from cognee.modules.migration.sources.base import MemorySource


class COGXArchiveSource(MemorySource):
    """Stream records from a COGX archive directory.

    Defaults to ``mode="preserve"``: cognee-origin archives already carry an
    extracted graph (plus raw nodes for full fidelity), so the restore is
    zero-LLM — matching the default of ``cognee.push()`` and the remember
    router. Pass ``mode="hybrid"`` to additionally re-cognify the raw content,
    or ``mode="re-derive"`` for extraction-only imports.

    The constructor reads the archive's side files, and the import acts on them:

    - ``source_system`` and ``migration_revision`` come from the manifest. For
      preserve and hybrid imports, the import re-stamps the target store back to
      ``migration_revision`` when the target's stamp is newer and this code
      knows the archive's revision, so the next migration run upgrades the
      imported raw nodes. Without a manifest,
      ``source_system`` stays ``"cogx"`` and ``migration_revision`` stays None.
    - ``social_layer`` comes from ``permissions.json``, which
      ``export(include_permissions=True)`` writes. The import then creates any
      missing owner and grantee accounts (existing accounts are matched by
      email and left unchanged), runs as the archived owner and re-applies the
      dataset grants. That file holds emails and password hashes, so the
      importing user must be a superuser; otherwise the import raises
      PermissionDeniedError.

    Raises ValueError when the archive was written by a newer major COGX
    version than this reader supports, or when ``mode`` is not one of
    ``"re-derive"``, ``"preserve"`` or ``"hybrid"``.
    """

    source_system = "cogx"

    def __init__(self, directory: str | Path, mode: str = "preserve"):
        super().__init__(mode=mode)
        self.directory = Path(directory)
        # read_manifest validates the archive's cogx_version (raises ValueError
        # when the archive is ahead of this reader).
        manifest = read_manifest(self.directory)
        if manifest is not None:
            self.source_system = manifest.source_system
            # Cognee-origin archives carry the source store's stamped
            # data-migration revision; the import re-stamps to it (see
            # MemorySource.migration_revision). Absent on older archives
            # and external-system exports -> None.
            self.migration_revision = manifest.migration_revision
        # Present only when exported with include_permissions=True.
        self.social_layer = read_social_layer(self.directory)

    async def records(self) -> AsyncIterator[COGXRecord]:
        """Yield typed records, then raw graph nodes, re-reading the archive on each call.

        Each call starts a fresh pass, which the streaming preserve-mode import
        needs. Raises FileNotFoundError when the archive path is not a directory.
        """
        for record in read_archive(self.directory):
            yield record
