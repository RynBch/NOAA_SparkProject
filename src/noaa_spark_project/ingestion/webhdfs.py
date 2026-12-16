"""Client WebHDFS minimal (API REST du NameNode), sans dépendance Hadoop dans le conteneur.

Écriture en deux temps, comme le prévoit WebHDFS : le NameNode répond par une
redirection vers un DataNode, qui reçoit ensuite le contenu du fichier.
"""
import requests


class WebHDFS:
    def __init__(self, base_url, user, session=None):
        self.base = base_url.rstrip("/") + "/webhdfs/v1"
        self.user = user
        self.s = session or requests.Session()

    def _url(self, path):
        return self.base + (path if path.startswith("/") else "/" + path)

    def _params(self, op, **extra):
        return {"op": op, "user.name": self.user, **{k: v for k, v in extra.items() if v is not None}}

    def status(self, path):
        """FileStatus d'un chemin, ou None s'il n'existe pas."""
        r = self.s.get(self._url(path), params=self._params("GETFILESTATUS"), timeout=60)
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()["FileStatus"]

    def mkdirs(self, path):
        r = self.s.put(self._url(path), params=self._params("MKDIRS"), timeout=60)
        r.raise_for_status()
        return r.json()["boolean"]

    def upload(self, local_path, hdfs_path, overwrite=False):
        r = self.s.put(self._url(hdfs_path), params=self._params("CREATE", overwrite=str(overwrite).lower()),
                       allow_redirects=False, timeout=60)
        if r.status_code != 307:
            r.raise_for_status()
            raise IOError(f"WebHDFS CREATE sans redirection ({r.status_code}) : {r.text[:200]}")
        with open(local_path, "rb") as f:
            r2 = self.s.put(r.headers["Location"], data=f, timeout=(30, 1800),
                            headers={"Content-Type": "application/octet-stream"})
        r2.raise_for_status()

    def write_text(self, hdfs_path, text, overwrite=True):
        r = self.s.put(self._url(hdfs_path), params=self._params("CREATE", overwrite=str(overwrite).lower()),
                       allow_redirects=False, timeout=60)
        if r.status_code != 307:
            r.raise_for_status()
        r2 = self.s.put(r.headers["Location"], data=text.encode("utf-8"), timeout=120,
                        headers={"Content-Type": "application/octet-stream"})
        r2.raise_for_status()

    def read_text(self, hdfs_path):
        r = self.s.get(self._url(hdfs_path), params=self._params("OPEN"), timeout=120)
        r.raise_for_status()
        return r.content.decode("utf-8")

    def content_summary(self, path):
        """length = taille logique ; spaceConsumed = stockage physique (réplication comprise)."""
        r = self.s.get(self._url(path), params=self._params("GETCONTENTSUMMARY"), timeout=60)
        r.raise_for_status()
        return r.json()["ContentSummary"]

    def list(self, path):
        r = self.s.get(self._url(path), params=self._params("LISTSTATUS"), timeout=60)
        r.raise_for_status()
        return r.json()["FileStatuses"]["FileStatus"]

    def walk_files(self, path):
        """Tous les fichiers sous `path` : (chemin, FileStatus)."""
        for st in self.list(path):
            enfant = f"{path.rstrip('/')}/{st['pathSuffix']}"
            if st["type"] == "DIRECTORY":
                yield from self.walk_files(enfant)
            else:
                yield enfant, st
