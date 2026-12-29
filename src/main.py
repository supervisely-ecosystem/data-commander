import ast
import os
import re
import tempfile
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed, wait
from datetime import datetime
from queue import Queue
from threading import Lock
from typing import Any, Dict, List, Literal, Optional, Set, Tuple, Union
from uuid import UUID

import api_utils as api_utils
import requests
import supervisely as sly
from dotenv import load_dotenv
from supervisely import logger
from supervisely._utils import generate_free_name
from supervisely.annotation.tag_meta import TagApplicableTo, TagTargetType
from supervisely.api.api import ApiField
from supervisely.api.entities_collection_api import CollectionType, CollectionTypeFilter
from supervisely.api.labeling_job_api import LabelingJobInfo
from supervisely.geometry.closed_surface_mesh import ClosedSurfaceMesh
from supervisely.project.project_settings import LabelingInterface
from supervisely.project.volume_project import _create_volume_header
from supervisely.volume import stl_converter
from tqdm import tqdm

if sly.is_development():
    load_dotenv("local.env")
    load_dotenv(os.path.expanduser("~/supervisely.env"))


DATE_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"
UPLOAD_IMAGES_BATCH_SIZE = 1000

api = sly.Api(ignore_task_id=True)
executor = ThreadPoolExecutor(max_workers=5)
env_lock = Lock()
merged_meta = None
TASK_ID = None
cancel_deletion = False  # flag to cancel deletion of the source items
created_workflows = set()

if sly.is_development():
    api.app.workflow.enable()
    TASK_ID = os.getenv("TASK_ID", None)


class JSONKEYS:
    ACTION = "action"
    ACTION_COPY = "copy"
    ACTION_MOVE = "move"
    SOURCE = "source"
    DESTINATION = "destination"
    OPTIONS = "options"
    ITEMS = "items"
    TEAM = "team"
    WORKSPACE = "workspace"
    PROJECT = "project"
    DATASET = "dataset"
    ID = "id"
    NAME = "name"
    TYPE = "type"
    PRESERVE_SRC_DATE = "preserveSrcDate"
    CLONE_ANNOTATIONS = "cloneAnnotations"
    CONFLICT_RESOLUTION_MODE = "conflictResolutionMode"
    CONFLICT_SKIP = "skip"
    CONFLICT_RENAME = "rename"
    CONFLICT_REPLACE = "replace"
    IMAGE = "image"
    VIDEO = "video"
    VOLUME = "volume"
    POINTCLOUD = "pointcloud"
    POINTCLOUD_EPISODE = "pointcloud_episode"
    MESH = "mesh"
    REVIEW_STATUS = "reviewStatus"
    ACCEPTED = "accepted"
    REJECTED = "rejected"
    REVIEWED = "reviewed"
    COMPLETED = "completed"
    DONE = "done"
    NONE = "none"
    JOB = "job"
    QUEUE = "queue"
    COLLECTION = "collection"
    PRESERVE_SRC_STRUCTURE = "preserveStructure"
    TRANSFER_MODE = "transferMode"
    SAVE_IDS_TO_PROJECT_CUSTOM_DATA = "saveIdsToProjectCustomData"


class Level:
    TEAM = JSONKEYS.TEAM
    WORKSPACE = JSONKEYS.WORKSPACE
    PROJECT = JSONKEYS.PROJECT
    DATASET = JSONKEYS.DATASET


class Destination:
    def __init__(
        self,
        team_id: int,
        team_name: str,
        workspace_id: int,
        workspace_name: str,
        project_id: int,
        project_name: str,
        project_type: str,
        dataset_id: int,
        dataset_name: str,
    ):
        self.team_id = team_id
        self.team_name = team_name
        self.workspace_id = workspace_id
        self.workspace_name = workspace_name
        self.project_id = project_id
        self.project_name = project_name
        self.project_type = project_type
        self.dataset_id = dataset_id
        self.dataset_name = dataset_name
        self.level = self.detect_level()
        self.same_src_structure = False
        self.info = self.get_info()

    def get_info(self):
        if self.level == Level.DATASET:
            return api.dataset.get_info_by_id(self.dataset_id)
        if self.level == Level.PROJECT:
            return api.project.get_info_by_id(self.project_id)
        if self.level == Level.WORKSPACE:
            return api.workspace.get_info_by_id(self.workspace_id)
        return None

    def detect_level(self):
        if self.dataset_id is not None:
            return Level.DATASET
        if self.project_id is not None:
            return Level.PROJECT
        if self.workspace_id is not None:
            return Level.WORKSPACE
        if self.team_id is not None:
            return Level.TEAM
        return None

    def from_dict(d: Dict[Any, Dict]):
        return Destination(
            d.get(JSONKEYS.TEAM, {}).get(JSONKEYS.ID, None),
            d.get(JSONKEYS.TEAM, {}).get(JSONKEYS.NAME, None),
            d.get(JSONKEYS.WORKSPACE, {}).get(JSONKEYS.ID, None),
            d.get(JSONKEYS.WORKSPACE, {}).get(JSONKEYS.NAME, None),
            d.get(JSONKEYS.PROJECT, {}).get(JSONKEYS.ID, None),
            d.get(JSONKEYS.PROJECT, {}).get(JSONKEYS.NAME, None),
            d.get(JSONKEYS.PROJECT, {}).get(JSONKEYS.TYPE, None),
            d.get(JSONKEYS.DATASET, {}).get(JSONKEYS.ID, None),
            d.get(JSONKEYS.DATASET, {}).get(JSONKEYS.NAME, None),
        )


class Source:
    def __init__(
        self,
        team_id: int,
        team_name: str,
        workspace_id: int,
        workspace_name: str,
        project_id: int = None,
        project_name: str = None,
        project_type: str = None,
        dataset_id: int = None,
        dataset_name: str = None,
        items: List[Dict] = None,
    ):
        self.team_id = team_id
        self.team_name = team_name
        self.workspace_id = workspace_id
        self.workspace_name = workspace_name
        self.project_id = project_id
        self.project_name = project_name
        self.project_type = project_type
        self.dataset_id = dataset_id
        self.dataset_name = dataset_name
        self.items = items
        self.level = self.detect_level()
        self.info = self.get_info()

    def get_info(self):
        if self.level == Level.DATASET:
            return api.dataset.get_info_by_id(self.dataset_id)
        if self.level == Level.PROJECT:
            return api.project.get_info_by_id(self.project_id)
        if self.level == Level.WORKSPACE:
            return api.workspace.get_info_by_id(self.workspace_id)
        return None

    def detect_level(self):
        if self.dataset_id is not None:
            return Level.DATASET
        if self.project_id is not None:
            return Level.PROJECT
        if self.workspace_id is not None:
            return Level.WORKSPACE
        return None

    def from_dict(d: Dict[Any, Dict]):
        return Source(
            d.get(JSONKEYS.TEAM, {}).get(JSONKEYS.ID, None),
            d.get(JSONKEYS.TEAM, {}).get(JSONKEYS.NAME, None),
            d.get(JSONKEYS.WORKSPACE, {}).get(JSONKEYS.ID, None),
            d.get(JSONKEYS.WORKSPACE, {}).get(JSONKEYS.NAME, None),
            d.get(JSONKEYS.PROJECT, {}).get(JSONKEYS.ID, None),
            d.get(JSONKEYS.PROJECT, {}).get(JSONKEYS.NAME, None),
            d.get(JSONKEYS.PROJECT, {}).get(JSONKEYS.TYPE, None),
            d.get(JSONKEYS.DATASET, {}).get(JSONKEYS.ID, None),
            d.get(JSONKEYS.DATASET, {}).get(JSONKEYS.NAME, None),
            d.get(JSONKEYS.ITEMS, []),
        )


class Options:
    """
    Options for the cloning process.
    """

    def __init__(
        self,
        preserve_src_date: bool,
        clone_annotations: bool,
        conflict_resolution_mode: str,
        preserve_structure: bool = True,
        transfer_mode: str = JSONKEYS.ACTION_COPY,
    ):
        """
        :param preserve_src_date: Preserve the source date of the items.
        :type preserve_src_date: bool
        :param clone_annotations: Clone the annotations of the items.
        :type clone_annotations: bool
        :param conflict_resolution_mode: The conflict resolution mode.
        :type conflict_resolution_mode: str
        :param preserve_structure: Preserve the source structure of the items.
        :type preserve_structure: bool
        :param transfer_mode: The transfer mode describes if the items should be copied or moved.
        :type transfer_mode: str
        """
        self.preserve_src_date = preserve_src_date
        self.clone_annotations = clone_annotations
        self.conflict_resolution_mode = conflict_resolution_mode
        self.preserve_structure = preserve_structure
        self.transfer_mode = transfer_mode

    def __str__(self):
        return (
            f"{JSONKEYS.PRESERVE_SRC_STRUCTURE}: {self.preserve_structure}, "
            f"{JSONKEYS.PRESERVE_SRC_DATE}: {self.preserve_src_date}, "
            f"{JSONKEYS.CLONE_ANNOTATIONS}: {self.clone_annotations}, "
            f"{JSONKEYS.CONFLICT_RESOLUTION_MODE}: {self.conflict_resolution_mode}, "
            f"{JSONKEYS.TRANSFER_MODE}: {self.transfer_mode}"
        )

    def from_dict(d: Dict[Any, Any]):
        return Options(
            d.get(JSONKEYS.PRESERVE_SRC_DATE, False),
            d.get(JSONKEYS.CLONE_ANNOTATIONS, False),
            d.get(JSONKEYS.CONFLICT_RESOLUTION_MODE, JSONKEYS.CONFLICT_RENAME),
            d.get(JSONKEYS.PRESERVE_SRC_STRUCTURE, True),
            d.get(JSONKEYS.TRANSFER_MODE, JSONKEYS.ACTION_COPY),
        )

    def to_dict(self):
        return {
            JSONKEYS.PRESERVE_SRC_DATE: self.preserve_src_date,
            JSONKEYS.CLONE_ANNOTATIONS: self.clone_annotations,
            JSONKEYS.CONFLICT_RESOLUTION_MODE: self.conflict_resolution_mode,
            JSONKEYS.PRESERVE_SRC_STRUCTURE: self.preserve_structure,
            JSONKEYS.TRANSFER_MODE: self.transfer_mode,
        }


def extract_state_from_env():
    """
    This is a helper function to extract the state from the environment variables.
    The state is provided by the modal window in Supervisely.

    :State example:

         .. code-block:: json

            {
                "items": [
                    {
                        "id": 329,
                        "name": "DS2",
                        "type": "dataset"
                    }
                ],
                "action": "copy",
                "source": {
                    "team": {
                        "id": 10,
                        "name": "Team of admin"
                    },
                    "project": {
                        "id": 172,
                        "name": "Purple Collectible",
                        "type": "images"
                    },
                    "workspace": {
                        "id": 9,
                        "name": "First Workspace"
                    }
                },
                "options": {
                    "preserveSrcDate": false,
                    "cloneAnnotations": true,
                    "conflictResolutionMode": "rename",
                    "saveIdsToProjectCustomData": false
                },
                "destination": {
                    "team": {
                        "id": 10,
                        "name": "Team of admin"
                    },
                    "project": {
                        "id": 173,
                        "name": "New Purple Collectible",
                        "type": "images"
                    },
                    "workspace": {
                        "id": 9,
                        "name": "First Workspace"
                    }
                }
            }
    """

    base = "modal.state"
    state = {}
    for key, value in os.environ.items():
        state_part = state
        if key.startswith(base):
            key = key.replace(base + ".", "")
            parts = key.split(".")
            while len(parts) > 1:
                part = parts.pop(0)
                state_part.setdefault(part, {})
                state_part = state_part[part]
            part = parts.pop(0)
            if value[0] == "[" or value.isdigit():
                state_part[part] = ast.literal_eval(value)
            elif value in ["True", "true", "False", "false"]:
                state_part[part] = value in ["True", "true"]
            else:
                state_part[part] = value
    return state


class CreatedDataset:
    def __init__(
        self,
        src: Union[sly.DatasetInfo, sly.ProjectInfo],
        dst_dataset: sly.DatasetInfo,
        conflict_resolution_result: Literal["copied", "skipped", "replaced", "renamed"],
    ):
        self.src = src
        self.dst_dataset = dst_dataset
        self.conflict_resolution_result = conflict_resolution_result


def rename(info, new_name, to_remove_info):
    api.image.rename(to_remove_info.id, to_remove_info.name + "__to_remove")
    api.image.rename(info.id, new_name)
    return info, to_remove_info


def maybe_replace(src: List, dst: List, to_rename: Dict, existing: Dict):
    if len(to_rename) == 0:
        return src, dst
    rename_tasks = []
    for dst_image_info in dst:
        if dst_image_info.name in to_rename:
            new_name = to_rename[dst_image_info.name]
            to_remove_info = existing[new_name]
            rename_tasks.append(
                executor.submit(rename, dst_image_info, new_name, to_remove_info)
            )
    to_remove = []
    for task in as_completed(rename_tasks):
        _, to_remove_info = task.result()
        to_remove.append(to_remove_info)
    if len(to_remove) > 0:
        run_in_executor(
            api.image.remove_batch,
            [info.id for info in to_remove],
            batch_size=len(to_remove),
        )
    return src, dst


def is_name_taken_error(e: Exception) -> bool:
    return (
        isinstance(e, requests.exceptions.HTTPError)
        and e.response is not None
        and e.response.status_code == 400
        and "already exists" in e.response.text
    )


def add_skipping_taken_names(add_f, names: List[str], infos: List, list_dst_f):
    """Add items for the "skip" conflict mode: `add_f(names, infos)` returns the added infos.

    The destination is read once before the copy. If another task adds some of the same names
    meanwhile, the server rejects the whole request with 400 "already exists": re-read the
    destination, skip the items whose names are taken now and add the rest once more.
    Returns the source infos that were added and their copies, in the same order.
    """
    try:
        return infos, add_f(names, infos)
    except Exception as e:
        if not is_name_taken_error(e):
            raise
    taken = {info.name for info in list_dst_f()}
    keep = [i for i, name in enumerate(names) if name not in taken]
    logger.info(
        "Names were taken in the destination during the copy. Skipped %d items",
        len(names) - len(keep),
    )
    if len(keep) == 0:
        return [], []
    infos = [infos[i] for i in keep]
    return infos, add_f([names[i] for i in keep], infos)


def clone_images_with_annotations(
    image_infos: List[sly.ImageInfo],
    dst_dataset_id: int,
    project_meta: sly.ProjectMeta,
    options,
    progress_cb=None,
) -> List[sly.ImageInfo]:
    existing = run_in_executor(api.image.get_list, dst_dataset_id)
    existing = {info.name: info for info in existing}
    if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_SKIP:
        len_before = len(image_infos)
        image_infos = [info for info in image_infos if info.name not in existing]
        if progress_cb is not None:
            progress_cb(len_before - len(image_infos))
    src_existing = set()
    if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] in [
        JSONKEYS.CONFLICT_SKIP,
        JSONKEYS.CONFLICT_REPLACE,
    ]:
        len_before = len(image_infos)
        non_duplicate = []
        for image_info in image_infos:
            if image_info.name not in src_existing:
                non_duplicate.append(image_info)
                src_existing.add(image_info.name)
        image_infos = non_duplicate
        if progress_cb is not None:
            progress_cb(len_before - len(image_infos))
        if len(image_infos) != len_before:
            logger.info(
                "Some images were skipped due to name conflicts within source images."
            )

    if len(image_infos) == 0:
        return []

    def _copy_imgs(
        names,
        infos,
        options,
    ):
        def _add(names, infos):
            return api_utils.images_bulk_add(
                api,
                dst_dataset_id,
                names,
                infos,
                perserve_dates=options[JSONKEYS.PRESERVE_SRC_DATE],
            )

        if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_SKIP:
            return add_skipping_taken_names(
                _add, names, infos, lambda: api.image.get_list(dst_dataset_id)
            )
        return infos, _add(names, infos)

    def _copy_anns(src: List[sly.ImageInfo], dst: List[sly.ImageInfo]):
        by_dataset = defaultdict(list)
        for src_info, dst_info in zip(src, dst):
            by_dataset[src_info.dataset_id].append((src_info, dst_info))
        for pairs in by_dataset.values():
            src_ids = [info[0].id for info in pairs]
            dst_ids = [info[1].id for info in pairs]
            try:
                api.annotation.copy_batch_by_ids(
                    src_ids,
                    dst_ids,
                    save_source_date=options[JSONKEYS.PRESERVE_SRC_DATE],
                )
            except Exception as e:
                if "Some users are not members of the destination group" in str(e):
                    raise ValueError(
                        "Unable to copy annotations. Annotation creator is not a member of the destination team."
                    ) from e
                else:
                    raise e

        return src, dst

    reserved_names = set(existing.keys())
    to_rename = {}  # {new_name: old_name}
    upload_images_tasks = {}  # {task: batch size}
    for src_image_infos_batch in sly.batched(image_infos, UPLOAD_IMAGES_BATCH_SIZE):
        names = [info.name for info in src_image_infos_batch]
        now = datetime.now().strftime("%Y_%m_%d_%H_%M_%S")

        if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] in [
            JSONKEYS.CONFLICT_RENAME,
            JSONKEYS.CONFLICT_REPLACE,
        ]:
            for i, name in enumerate(names):
                j = 0
                if name in reserved_names:
                    new_name = name
                    while new_name in reserved_names:
                        if j == 0:
                            new_name = (
                                ".".join(name.split(".")[:-1])
                                + "_"
                                + now
                                + "."
                                + name.split(".")[-1]
                            )
                        else:
                            new_name = (
                                ".".join(name.split(".")[:-1])
                                + "_"
                                + now
                                + f"_{j}"
                                + "."
                                + name.split(".")[-1]
                            )
                        j += 1
                    names[i] = new_name
                    if (
                        options[JSONKEYS.CONFLICT_RESOLUTION_MODE]
                        == JSONKEYS.CONFLICT_REPLACE
                    ):
                        to_rename[names[i]] = name
                    reserved_names.add(new_name)
        task = executor.submit(
            _copy_imgs,
            names=names,
            infos=src_image_infos_batch,
            options=options,
        )
        upload_images_tasks[task] = len(src_image_infos_batch)

    replace_tasks = []
    local_executor = ThreadPoolExecutor(max_workers=5)
    src_id_to_dst_image_info = {}
    for task in as_completed(upload_images_tasks):
        src_image_infos, uploaded_images_infos = task.result()
        if progress_cb is not None:
            progress_cb(upload_images_tasks[task] - len(src_image_infos))
        if len(src_image_infos) == 0:
            continue
        for s, d in zip(src_image_infos, uploaded_images_infos):
            src_id_to_dst_image_info[s.id] = d
        if options[JSONKEYS.CLONE_ANNOTATIONS]:
            upload_anns_tasks = []
            for src_batch, dst_batch in zip(
                sly.batched(src_image_infos), sly.batched(uploaded_images_infos)
            ):
                upload_anns_tasks.append(
                    executor.submit(_copy_anns, src_batch, dst_batch)
                )
            for task in as_completed(upload_anns_tasks):
                src_batch, dst_batch = task.result()
                replace_tasks.append(
                    local_executor.submit(
                        maybe_replace, src_batch, dst_batch, to_rename, existing
                    )
                )
        else:
            replace_tasks.append(
                local_executor.submit(
                    maybe_replace,
                    src_image_infos,
                    uploaded_images_infos,
                    to_rename,
                    existing,
                )
            )

    for task in as_completed(replace_tasks):
        src, _ = task.result()
        if progress_cb is not None:
            progress_cb(len(src))

    # an item skipped because its name was taken during the copy has no copy
    return [
        src_id_to_dst_image_info[info.id]
        for info in image_infos
        if info.id in src_id_to_dst_image_info
    ]


def clone_videos_with_annotations(
    video_infos: List[sly.api.video_api.VideoInfo],
    dst_dataset_id: int,
    project_meta: sly.ProjectMeta,
    options,
    progress_cb=None,
) -> List[sly.api.video_api.VideoInfo]:
    if len(video_infos) == 0:
        return []

    existing = run_in_executor(api.video.get_list, dst_dataset_id)
    existing = {info.name: info for info in existing}
    if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_SKIP:
        len_before = len(video_infos)
        video_infos = [info for info in video_infos if info.name not in existing]
        if progress_cb is not None:
            progress_cb(len_before - len(video_infos))

    if len(video_infos) == 0:
        return []

    def _copy_videos(
        names: List[str],
        infos: List[sly.api.video_api.VideoInfo],
    ):
        def _add(names, infos):
            return api.video.upload_ids(
                dst_dataset_id,
                names=names,
                ids=[info.id for info in infos],
                metas=[info.meta for info in infos],
                infos=infos,
            )

        if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_SKIP:
            return add_skipping_taken_names(
                _add, names, infos, lambda: api.video.get_list(dst_dataset_id)
            )
        return infos, _add(names, infos)

    def _copy_anns(
        src: List[sly.api.video_api.VideoInfo], dst: List[sly.api.video_api.VideoInfo]
    ):
        # collection items can come from different source datasets, and
        # download_bulk requires all ids to belong to the same one
        by_src_dataset = defaultdict(list)
        for src_info, dst_info in zip(src, dst):
            by_src_dataset[src_info.dataset_id].append((src_info, dst_info))

        tasks = []
        for src_dataset_id, pairs in by_src_dataset.items():
            src_batch = [pair[0] for pair in pairs]
            dst_batch = [pair[1] for pair in pairs]
            anns_jsons = run_in_executor(
                api.video.annotation.download_bulk,
                src_dataset_id,
                [info.id for info in src_batch],
            )
            dst_ids = [info.id for info in dst_batch]

            if project_meta.labeling_interface == LabelingInterface.MULTIVIEW:
                logger.info("Uploading multiview video annotations...")
                anns = []
                key_id_map = sly.KeyIdMap()
                for ann_json in anns_jsons:
                    ann = sly.VideoAnnotation.from_json(ann_json, project_meta, key_id_map)
                    anns.append(ann)
                tasks.append(
                    executor.submit(
                        api.video.annotation.upload_anns_multiview, dst_ids, anns
                    )
                )
            else:
                for ann_json, dst_id in zip(anns_jsons, dst_ids):
                    key_id_map = sly.KeyIdMap()
                    ann = sly.VideoAnnotation.from_json(ann_json, project_meta, key_id_map)
                    tasks.append(
                        executor.submit(
                            api.video.annotation.append, dst_id, ann, key_id_map
                        )
                    )
        for task in as_completed(tasks):
            task.result()
        return src, dst

    def _maybe_copy_anns_and_replace(src, dst):
        if options[JSONKEYS.CLONE_ANNOTATIONS]:
            src, dst = _copy_anns(src, dst)
        return maybe_replace(src, dst, to_rename, existing)

    to_rename = {}
    upload_videos_tasks = {}  # {task: batch size}
    for src_video_infos in sly.batched(video_infos):
        names = [info.name for info in src_video_infos]
        now = datetime.now().strftime("%Y_%m_%d_%H_%M_%S")

        if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] in [
            JSONKEYS.CONFLICT_RENAME,
            JSONKEYS.CONFLICT_REPLACE,
        ]:
            for i, name in enumerate(names):
                if name in existing:
                    names[i] = (
                        ".".join(name.split(".")[:-1])
                        + "_"
                        + now
                        + "."
                        + name.split(".")[-1]
                    )
                    if (
                        options[JSONKEYS.CONFLICT_RESOLUTION_MODE]
                        == JSONKEYS.CONFLICT_REPLACE
                    ):
                        to_rename[names[i]] = name

        task = executor.submit(
            _copy_videos,
            names=names,
            infos=src_video_infos,
        )
        upload_videos_tasks[task] = len(src_video_infos)

    local_executor = ThreadPoolExecutor(max_workers=5)
    replace_tasks = []
    src_id_to_dst_info = {}
    for task in as_completed(upload_videos_tasks):
        src_video_infos, uploaded_video_infos = task.result()
        if progress_cb is not None:
            progress_cb(upload_videos_tasks[task] - len(src_video_infos))
        if len(src_video_infos) == 0:
            continue
        for s, d in zip(src_video_infos, uploaded_video_infos):
            src_id_to_dst_info[s.id] = d
        replace_tasks.append(
            local_executor.submit(
                _maybe_copy_anns_and_replace, src_video_infos, uploaded_video_infos
            )
        )

    for task in as_completed(replace_tasks):
        src, _ = task.result()
        if progress_cb is not None:
            progress_cb(len(src))

    # an item skipped because its name was taken during the copy has no copy
    return [src_id_to_dst_info[info.id] for info in video_infos if info.id in src_id_to_dst_info]


def clone_volumes_with_annotations(
    volume_infos: List[sly.api.volume_api.VolumeInfo],
    dst_dataset_id: int,
    project_meta: sly.ProjectMeta,
    options,
    progress_cb=None,
) -> List[sly.api.volume_api.VolumeInfo]:
    existing = run_in_executor(api.volume.get_list, dst_dataset_id)
    existing = {info.name: info for info in existing}
    if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_SKIP:
        volume_infos = [info for info in volume_infos if info.name not in existing]

    if len(volume_infos) == 0:
        return []

    def _copy_volumes(
        names: List[str],
        infos: List[sly.api.volume_api.VolumeInfo],
    ):
        def _add(names, infos):
            return api.volume.upload_hashes(
                dataset_id=dst_dataset_id,
                names=names,
                hashes=[info.hash for info in infos],
                metas=[info.meta for info in infos],
            )

        if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_SKIP:
            return add_skipping_taken_names(
                _add, names, infos, lambda: api.volume.get_list(dst_dataset_id)
            )
        return infos, _add(names, infos)

    def _copy_anns(
        src: List[sly.api.volume_api.VolumeInfo],
        dst: List[sly.api.volume_api.VolumeInfo],
    ):
        global cancel_deletion
        # collection items can come from different source datasets, and
        # download_bulk requires all ids to belong to the same one
        by_src_dataset = defaultdict(list)
        for src_info, dst_info in zip(src, dst):
            by_src_dataset[src_info.dataset_id].append((src_info, dst_info))

        tasks = []
        mask3d_tmp_dir = tempfile.mkdtemp()
        mask_ids = []
        mask_paths = []
        key_id_map = sly.KeyIdMap()
        set_csm_warning = False
        for src_dataset_id, pairs in by_src_dataset.items():
            src_batch = [pair[0] for pair in pairs]
            dst_batch = [pair[1] for pair in pairs]
            ann_jsons = run_in_executor(
                api.volume.annotation.download_bulk,
                src_dataset_id,
                [info.id for info in src_batch],
            )
            for ann_json, dst_info in zip(ann_jsons, dst_batch):
                ann = sly.VolumeAnnotation.from_json(ann_json, project_meta, key_id_map)
                sf_idx_to_remove = []
                for idx, sf in enumerate(ann.spatial_figures):
                    figure_id = key_id_map.get_figure_id(sf.key())
                    if sf.geometry.name() == sly.Mask3D.name():
                        mask_ids.append(figure_id)
                        mask_paths.append(os.path.join(mask3d_tmp_dir, sf.key().hex))
                    if sf.geometry.name() == ClosedSurfaceMesh.name():
                        sf_idx_to_remove.append(idx)
                        set_csm_warning = True
                        cancel_deletion = True
                sf_idx_to_remove.reverse()
                for idx in sf_idx_to_remove:
                    ann.spatial_figures.pop(idx)
                run_in_executor(
                    api.volume.figure.download_sf_geometries, mask_ids, mask_paths
                )
                tasks.append(
                    executor.submit(
                        api.volume.annotation.append,
                        dst_info.id,
                        ann,
                        key_id_map,
                        # volume_info=dst_info, # * some fields may be missing in dst_info
                    )
                )

        for task in as_completed(tasks):
            task.result()
        progress_masks = tqdm(
            total=len(mask_paths), desc="Uploading Mask 3D geometries"
        )
        for file in mask_paths:
            with open(file, "rb") as f:
                key = UUID(os.path.basename(f.name))
                api.volume.figure.upload_sf_geometries(
                    [key], {key: f.read()}, key_id_map
                )
            progress_masks.update(1)
        progress_masks.close()
        if set_csm_warning:
            logger.warning(
                "Closed Surface Meshes are no longer supported. Skipped copying."
            )
        set_csm_warning = False
        return src, dst

    def _maybe_copy_anns_and_replace(src, dst):
        if options[JSONKEYS.CLONE_ANNOTATIONS]:
            src, dst = _copy_anns(src, dst)
        return maybe_replace(src, dst, to_rename, existing)

    to_rename = {}
    upload_volumes_tasks = {}  # {task: batch size}
    for src_volume_infos in sly.batched(volume_infos):
        names = [info.name for info in src_volume_infos]
        now = datetime.now().strftime("%Y_%m_%d_%H_%M_%S")

        if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] in [
            JSONKEYS.CONFLICT_RENAME,
            JSONKEYS.CONFLICT_REPLACE,
        ]:
            for i, name in enumerate(names):
                if name in existing:
                    names[i] = (
                        ".".join(name.split(".")[:-1])
                        + "_"
                        + now
                        + "."
                        + name.split(".")[-1]
                    )
                    if (
                        options[JSONKEYS.CONFLICT_RESOLUTION_MODE]
                        == JSONKEYS.CONFLICT_REPLACE
                    ):
                        to_rename[names[i]] = name

        task = executor.submit(
            _copy_volumes,
            names=names,
            infos=src_volume_infos,
        )
        upload_volumes_tasks[task] = len(src_volume_infos)

    local_executor = ThreadPoolExecutor(max_workers=5)
    replace_tasks = []
    src_id_to_dst_info = {}
    for task in as_completed(upload_volumes_tasks):
        src_volume_infos, uploaded_volume_infos = task.result()
        if progress_cb is not None:
            progress_cb(upload_volumes_tasks[task] - len(src_volume_infos))
        if len(src_volume_infos) == 0:
            continue
        for s, d in zip(src_volume_infos, uploaded_volume_infos):
            src_id_to_dst_info[s.id] = d
        replace_tasks.append(
            local_executor.submit(
                _maybe_copy_anns_and_replace, src_volume_infos, uploaded_volume_infos
            )
        )

    for task in as_completed(replace_tasks):
        src, _ = task.result()
        if progress_cb is not None:
            progress_cb(len(src))

    # an item skipped because its name was taken during the copy has no copy
    return [src_id_to_dst_info[info.id] for info in volume_infos if info.id in src_id_to_dst_info]


def clone_pointclouds_with_annotations(
    pointcloud_infos: List[sly.api.pointcloud_api.PointcloudInfo],
    dst_dataset_id: int,
    project_meta: sly.ProjectMeta,
    options,
    progress_cb=None,
) -> List[sly.api.pointcloud_api.PointcloudInfo]:
    existing = api.pointcloud.get_list(dst_dataset_id)
    existing = {info.name: info for info in existing}
    if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_SKIP:
        pointcloud_infos = [
            info for info in pointcloud_infos if info.name not in existing
        ]

    if len(pointcloud_infos) == 0:
        return []

    def _copy_pointclouds(names, infos):
        plain = [i for i, info in enumerate(infos) if not api_utils.is_octree_pointcloud(info)]
        octree = [i for i, info in enumerate(infos) if api_utils.is_octree_pointcloud(info)]

        def _add_by_hash(names, indices):
            return api.pointcloud.upload_hashes(
                dataset_id=dst_dataset_id,
                names=names,
                hashes=[infos[i].hash for i in indices],
                metas=[infos[i].meta for i in indices],
            )

        def _copy_by_id(names, indices):
            # An octree point cloud cannot be added by hash: copy the entity, which shares its octree.
            return api_utils.pointclouds_copy(
                api, dst_dataset_id, names, [infos[i] for i in indices]
            )

        uploaded = {}
        for indices, add_f in ((plain, _add_by_hash), (octree, _copy_by_id)):
            if len(indices) == 0:
                continue
            if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_SKIP:
                indices, added = add_skipping_taken_names(
                    add_f,
                    [names[i] for i in indices],
                    indices,
                    lambda: api.pointcloud.get_list(dst_dataset_id),
                )
            else:
                added = add_f([names[i] for i in indices], indices)
            uploaded.update(zip(indices, added))
        added_indices = sorted(uploaded)
        return [infos[i] for i in added_indices], [uploaded[i] for i in added_indices]

    def _copy_anns(src, dst):
        copied = api_utils.pointclouds_annotations_copy(
            api,
            src_dataset_id,
            dst_dataset_id,
            dst_dataset.project_id,
            copies={s.id: d.id for s, d in zip(src, dst)},
            class_ids=class_ids,
            tag_ids=tag_ids,
        )
        with objects_lock:
            copied_objects.update(copied)
        return src, dst

    def _add_related_images(images):
        for batch in sly.batched(images, batch_size=100):
            try:
                api.pointcloud.add_related_images(batch)
            except requests.exceptions.HTTPError as e:
                if e.response.status_code != 400 or "already exists" not in e.response.text:
                    raise
                # The related images of a removed point cloud stay: hidden from the listing,
                # they keep their names. Name the rest of the batch after their point cloud.
                attached = {
                    (image[ApiField.ENTITY_ID], image[ApiField.NAME])
                    for image in api.pointcloud.get_list_related_images_batch(
                        dst_dataset_id, list({image[ApiField.ENTITY_ID] for image in batch})
                    )
                }
                rest = [
                    image
                    for image in batch
                    if (image[ApiField.ENTITY_ID], image[ApiField.NAME]) not in attached
                ]
                with related_names_lock:
                    for image in rest:
                        stem, ext = os.path.splitext(image[ApiField.NAME])
                        image[ApiField.NAME] = generate_free_name(
                            related_names, f"{stem}_{image[ApiField.ENTITY_ID]}{ext}", True, True
                        )
                if len(rest) > 0:
                    logger.info(
                        "Related image names are held by hidden images; renamed %d", len(rest)
                    )
                    api.pointcloud.add_related_images(rest)

    def _copy_related_images(src, dst):
        dst_ids = {s.id: d.id for s, d in zip(src, dst)}
        images = api.pointcloud.get_list_related_images_batch(src_dataset_id, list(dst_ids))
        if len(images) == 0:
            return
        # names are unique within a dataset, among point clouds and related images alike
        with related_names_lock:
            images = [
                {
                    ApiField.ENTITY_ID: dst_ids[image[ApiField.ENTITY_ID]],
                    ApiField.NAME: generate_free_name(
                        related_names, image[ApiField.NAME], True, True
                    ),
                    ApiField.IMAGE_ID: image[ApiField.ID],
                    ApiField.META: image[ApiField.META],
                }
                for image in images
            ]
        _add_related_images(images)

    def _copy_anns_and_related_images_and_replace(src, dst):
        if options[JSONKEYS.CLONE_ANNOTATIONS]:
            src, dst = _copy_anns(src, dst)
        _copy_related_images(src, dst)
        return maybe_replace(src, dst, to_rename, existing)

    def _verify_copies():
        # A move removes the source only after this; a copy only warns.
        moving = options.get(JSONKEYS.TRANSFER_MODE) == JSONKEYS.ACTION_MOVE
        checks = api_utils.POINTCLOUD_COPY_CHECKS
        if not options[JSONKEYS.CLONE_ANNOTATIONS]:
            checks = ("related images",)
        copies = {info.id: src_id_to_dst_info[info.id].id for info in pointcloud_infos}
        logger.info("Verifying %d point cloud copies", len(copies), extra={"checks": checks})
        try:
            mismatches = api_utils.pointclouds_copy_mismatches(
                api, src_dataset_id, dst_dataset_id, copies, checks
            )
        except Exception:
            if moving:
                raise
            logger.warning("Could not verify the point cloud copies", exc_info=True)
            return
        if len(mismatches) == 0:
            return
        names = {info.id: info.name for info in pointcloud_infos}
        details = [
            f"{names[src_id]} (ID {src_id}, copy ID {copies[src_id]}): {', '.join(diff)}"
            for src_id, diff in mismatches.items()
        ]
        summary = (
            f"{len(details)} of {len(copies)} point cloud copies in dataset "
            f"{dst_dataset.name} (ID {dst_dataset_id}) differ from their source"
        )
        if not moving:
            logger.warning(summary, extra={"mismatches": details})
            return
        logger.error(summary, extra={"mismatches": details})
        note = ""
        if any(api_utils.RELATED_IMAGE_FIGURES in d for diff in mismatches.values() for d in diff):
            note = " Figures on related images are not copied yet, so these point clouds cannot be moved."
        raise RuntimeError(
            f"{summary}, so the source was not removed: {'; '.join(details[:5])}.{note} "
            'Delete those copies, or choose "Assign a new name" for conflicts, before moving again.'
        )

    src_dataset_id = pointcloud_infos[0].dataset_id
    dst_dataset = api.dataset.get_info_by_id(dst_dataset_id)
    # objects and tags are added by the destination project's class and tag IDs, mapped by name
    src_meta = api.project.get_meta(pointcloud_infos[0].project_id)
    dst_meta = api.project.get_meta(dst_dataset.project_id)
    dst_class_ids = {obj_class["title"]: obj_class["id"] for obj_class in dst_meta["classes"]}
    dst_tag_ids = {tag_meta["name"]: tag_meta["id"] for tag_meta in dst_meta["tags"]}
    class_ids = {
        obj_class["id"]: dst_class_ids[obj_class["title"]]
        for obj_class in src_meta["classes"]
        if obj_class["title"] in dst_class_ids
    }
    tag_ids = {
        tag_meta["id"]: dst_tag_ids[tag_meta["name"]]
        for tag_meta in src_meta["tags"]
        if tag_meta["name"] in dst_tag_ids
    }
    objects_lock = Lock()
    copied_objects = set()
    related_names_lock = Lock()
    related_names = set(existing)
    related_names.update(
        image[ApiField.NAME]
        for image in api.pointcloud.get_list_all_pages(
            "point-clouds.images.list",
            {ApiField.DATASET_ID: dst_dataset_id},
            convert_json_info_cb=lambda x: x,
        )
    )
    copy_pointcloud_tasks = {}  # {task: batch size}
    to_rename = {}
    for src_pcd_infos in sly.batched(pointcloud_infos):
        names = [info.name for info in src_pcd_infos]
        now = datetime.now().strftime("%Y_%m_%d_%H_%M_%S")
        if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] in [
            JSONKEYS.CONFLICT_RENAME,
            JSONKEYS.CONFLICT_REPLACE,
        ]:
            for i, name in enumerate(names):
                if name in existing:
                    names[i] = (
                        ".".join(name.split(".")[:-1])
                        + "_"
                        + now
                        + "."
                        + name.split(".")[-1]
                    )
                    if (
                        options[JSONKEYS.CONFLICT_RESOLUTION_MODE]
                        == JSONKEYS.CONFLICT_REPLACE
                    ):
                        to_rename[names[i]] = name

        related_names.update(names)
        task = executor.submit(_copy_pointclouds, names=names, infos=src_pcd_infos)
        copy_pointcloud_tasks[task] = len(src_pcd_infos)
    local_executor = ThreadPoolExecutor(max_workers=5)
    replace_tasks = []
    src_id_to_dst_info = {}
    for task in as_completed(copy_pointcloud_tasks):
        src_pcd_infos, uploaded_pcd_infos = task.result()
        if progress_cb is not None:
            progress_cb(copy_pointcloud_tasks[task] - len(src_pcd_infos))
        if len(src_pcd_infos) == 0:
            continue
        for s, d in zip(src_pcd_infos, uploaded_pcd_infos):
            src_id_to_dst_info[s.id] = d
        replace_tasks.append(
            local_executor.submit(
                _copy_anns_and_related_images_and_replace, src_pcd_infos, uploaded_pcd_infos
            )
        )

    for task in as_completed(replace_tasks):
        src, _ = task.result()
        if progress_cb is not None:
            progress_cb(len(src))

    # an item skipped because its name was taken during the copy has no copy
    pointcloud_infos = [info for info in pointcloud_infos if info.id in src_id_to_dst_info]
    if len(pointcloud_infos) == 0:
        return []
    if options[JSONKEYS.CLONE_ANNOTATIONS]:
        left_behind = api_utils.objects_count(api, src_dataset_id) - len(copied_objects)
        if left_behind > 0:
            # Only a copy of the whole dataset leaves objects behind for certain; a partial copy
            # also counts the objects of the point clouds it does not copy.
            whole = len(pointcloud_infos) == api_utils.pointclouds_count(api, src_dataset_id)
            (logger.warning if whole else logger.info)(
                "%d objects of the source dataset have no figures on the copied point clouds "
                "and were not copied",
                left_behind,
            )
    _verify_copies()
    return [src_id_to_dst_info[info.id] for info in pointcloud_infos]


def clone_pointcloud_episodes_with_annotations(
    pointcloud_episode_infos: List[sly.api.pointcloud_api.PointcloudInfo],
    dst_dataset_id: int,
    project_meta: sly.ProjectMeta,
    options,
    progress_cb=None,
) -> List[sly.api.pointcloud_api.PointcloudInfo]:
    existing_infos = api.pointcloud_episode.get_list(dst_dataset_id)
    frames_count = (
        max([info.meta.get("frame", 0) for info in existing_infos])
        if existing_infos
        else None
    )
    existing = {info.name: info for info in existing_infos}
    if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_SKIP:
        pointcloud_episode_infos = [
            info for info in pointcloud_episode_infos if info.name not in existing
        ]

    if len(pointcloud_episode_infos) == 0:
        return []

    src_dataset_id = pointcloud_episode_infos[0].dataset_id
    frame_to_pointcloud_ids = {}

    def _upload_hashes(infos):
        nonlocal frames_count
        names = [info.name for info in infos]
        hashes = [info.hash for info in infos]
        metas = []
        for info in infos:
            frames_count = frames_count + 1 if frames_count is not None else 0
            meta = {**info.meta, "frame": frames_count}
            metas.append(meta)
        now = datetime.now().strftime("%Y_%m_%d_%H_%M_%S")
        to_remove = []
        to_rename = {}
        for i, name in enumerate(names):
            if name in existing:
                if (
                    options[JSONKEYS.CONFLICT_RESOLUTION_MODE]
                    == JSONKEYS.CONFLICT_RENAME
                ):
                    names[i] = (
                        ".".join(name.split(".")[:-1])
                        + "_"
                        + now
                        + "."
                        + name.split(".")[-1]
                    )
                elif (
                    options[JSONKEYS.CONFLICT_RESOLUTION_MODE]
                    == JSONKEYS.CONFLICT_REPLACE
                ):
                    names[i] = (
                        ".".join(name.split(".")[:-1])
                        + "_"
                        + now
                        + "."
                        + name.split(".")[-1]
                    )
                    to_remove.append(name)
                    to_rename[names[i]] = name
        dst_infos = api.pointcloud_episode.upload_hashes(
            dataset_id=dst_dataset_id,
            names=names,
            hashes=hashes,
            metas=metas,
        )
        if to_remove:
            rm_ids = [info.id for info in existing_infos if info.name in to_remove]
            run_in_executor(api.image.remove_batch, rm_ids)
        if to_rename:
            rename_tasks = []
            for dst_info in dst_infos:
                if dst_info.name in to_rename:
                    rename_tasks.append(
                        executor.submit(
                            api.image.edit,
                            dst_info.id,
                            name=to_rename[dst_info.name],
                            # ? returns ImageInfo, but we need PointcloudEpisodeInfo ?
                        )
                    )
            for task in as_completed(rename_tasks):
                info = task.result()
                # ? workaround to update the name in dst_infos
                for idx, dst_info in enumerate(dst_infos):
                    if dst_info.id == info.id:
                        info_dict = api.pointcloud_episode.convert_info_to_json(
                            dst_info
                        )
                        if "name" in info_dict:
                            info_dict["name"] = to_rename[dst_info.name]
                            dst_infos[idx] = api.pointcloud_episode._convert_json_info(
                                info_dict
                            )
        return {src.id: dst for src, dst in zip(infos, dst_infos)}

    def _upload_single(src_id, dst_info, existing_names: Set[str]):
        frame_to_pointcloud_ids[dst_info.meta["frame"]] = dst_info.id

        rel_images = api.pointcloud_episode.get_list_related_images(id=src_id)
        if len(rel_images) != 0:
            rimg_infos = []
            for rel_img in rel_images:
                name = rel_img[sly.api.ApiField.NAME]
                name = generate_free_name(existing_names, name, "." in name, True)
                rimg_infos.append(
                    {
                        sly.api.ApiField.ENTITY_ID: dst_info.id,
                        sly.api.ApiField.NAME: name,
                        sly.api.ApiField.HASH: rel_img[sly.api.ApiField.HASH],
                        sly.api.ApiField.META: rel_img[sly.api.ApiField.META],
                    }
                )
            api.pointcloud_episode.add_related_images(rimg_infos)

        if progress_cb is not None:
            progress_cb()

    def _get_rimg_names(dataset_id):
        _ids = [info.id for info in existing_infos]
        if not _ids:
            return set()
        rimgs = api.pointcloud_episode.get_list_related_images_batch(dataset_id, _ids)
        return {info["name"] for info in rimgs}

    copy_imgs_tasks = []
    for batch in sly.batched(pointcloud_episode_infos):
        copy_imgs_tasks.append(executor.submit(_upload_hashes, batch))

    dst_infos_dict = {}
    if not options[JSONKEYS.CLONE_ANNOTATIONS]:
        for task in as_completed(copy_imgs_tasks):
            src_to_dst_dict = task.result()
            dst_infos_dict.update(src_to_dst_dict)
            if progress_cb is not None:
                progress_cb(len(dst_infos_dict))
        return [dst_infos_dict[src.id] for src in pointcloud_episode_infos]

    key_id_map = sly.KeyIdMap()
    ann_json = api.pointcloud_episode.annotation.download(src_dataset_id)
    ann = sly.PointcloudEpisodeAnnotation.from_json(
        data=ann_json, project_meta=project_meta, key_id_map=key_id_map
    )

    copy_anns_tasks = []
    for task in as_completed(copy_imgs_tasks):
        src_to_dst_dict = task.result()
        dst_infos_dict.update(src_to_dst_dict)
        existing_names = _get_rimg_names(dst_dataset_id)

        if options[JSONKEYS.CLONE_ANNOTATIONS]:
            for src_id, dst_info in src_to_dst_dict.items():
                copy_anns_tasks.append(
                    executor.submit(_upload_single, src_id, dst_info, existing_names)
                )

    for task in as_completed(copy_anns_tasks):
        task.result()
    api.pointcloud_episode.annotation.append(
        dataset_id=dst_dataset_id,
        ann=ann,
        frame_to_pointcloud_ids=frame_to_pointcloud_ids,
        key_id_map=key_id_map,
    )
    return [dst_infos_dict[src.id] for src in pointcloud_episode_infos]


def clone_meshes_with_annotations(
    mesh_infos: List[sly.MeshInfo],
    dst_dataset_id: int,
    project_meta: sly.ProjectMeta,
    options,
    progress_cb=None,
) -> List[sly.MeshInfo]:
    if len(mesh_infos) == 0:
        return []

    existing = run_in_executor(api.mesh.get_list, dst_dataset_id)
    existing = {info.name: info for info in existing}
    if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_SKIP:
        mesh_infos = [info for info in mesh_infos if info.name not in existing]

    if len(mesh_infos) == 0:
        return []

    src_dataset_id = mesh_infos[0].dataset_id

    def _copy_meshes(names, ids, metas, infos):
        # Server-side copy by source id (image-style); no download or re-upload.
        uploaded = api.mesh.upload_ids(
            dst_dataset_id,
            names=names,
            ids=ids,
            metas=metas,
        )
        return infos, uploaded

    def _copy_anns(src, dst):
        src_ids = [info.id for info in src]
        dst_ids = [info.id for info in dst]
        ann_jsons = run_in_executor(
            api.mesh.annotation.download_bulk, src_dataset_id, src_ids
        )
        tasks = []
        # Mesh annotations follow the image model: server IDs are inline in the
        # JSON, so the transfer dict can be appended directly (no KeyIdMap).
        for ann_json, dst_id in zip(ann_jsons, dst_ids):
            tasks.append(
                executor.submit(api.mesh.annotation.append, dst_id, ann_json)
            )
        for task in as_completed(tasks):
            task.result()
        return src, dst

    def _maybe_copy_anns_and_replace(src, dst):
        if options[JSONKEYS.CLONE_ANNOTATIONS]:
            src, dst = _copy_anns(src, dst)
        return maybe_replace(src, dst, to_rename, existing)

    to_rename = {}
    copy_mesh_tasks = []
    for src_mesh_infos in sly.batched(mesh_infos):
        names = [info.name for info in src_mesh_infos]
        ids = [info.id for info in src_mesh_infos]
        metas = [info.meta for info in src_mesh_infos]
        now = datetime.now().strftime("%Y_%m_%d_%H_%M_%S")
        if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] in [
            JSONKEYS.CONFLICT_RENAME,
            JSONKEYS.CONFLICT_REPLACE,
        ]:
            for i, name in enumerate(names):
                if name in existing:
                    names[i] = (
                        ".".join(name.split(".")[:-1])
                        + "_"
                        + now
                        + "."
                        + name.split(".")[-1]
                    )
                    if (
                        options[JSONKEYS.CONFLICT_RESOLUTION_MODE]
                        == JSONKEYS.CONFLICT_REPLACE
                    ):
                        to_rename[names[i]] = name

        copy_mesh_tasks.append(
            executor.submit(
                _copy_meshes,
                names=names,
                ids=ids,
                metas=metas,
                infos=src_mesh_infos,
            )
        )

    local_executor = ThreadPoolExecutor(max_workers=5)
    replace_tasks = []
    src_id_to_dst_info = {}
    for task in as_completed(copy_mesh_tasks):
        src_mesh_infos, uploaded_mesh_infos = task.result()
        for s, d in zip(src_mesh_infos, uploaded_mesh_infos):
            src_id_to_dst_info[s.id] = d
        replace_tasks.append(
            local_executor.submit(
                _maybe_copy_anns_and_replace, src_mesh_infos, uploaded_mesh_infos
            )
        )

    for task in as_completed(replace_tasks):
        src, _ = task.result()
        if progress_cb is not None:
            progress_cb(len(src))

    return [src_id_to_dst_info[info.id] for info in mesh_infos]


def clone_items(
    src_dataset_id,
    dst_dataset_id,
    project_type,
    project_meta,
    options,
    progress_cb=None,
    src_infos=None,
):
    if project_type == str(sly.ProjectType.IMAGES):
        if src_infos is None:
            src_infos = run_in_executor(api_utils.images_get_list, api, src_dataset_id)
        clone_f = clone_images_with_annotations
    elif project_type == str(sly.ProjectType.VIDEOS):
        if src_infos is None:
            src_infos = run_in_executor(api.video.get_list, src_dataset_id)
        clone_f = clone_videos_with_annotations
    elif project_type == str(sly.ProjectType.VOLUMES):
        if src_infos is None:
            src_infos = run_in_executor(api.volume.get_list, src_dataset_id)
        clone_f = clone_volumes_with_annotations
    elif project_type == str(sly.ProjectType.POINT_CLOUDS):
        if src_infos is None:
            src_infos = run_in_executor(api.pointcloud.get_list, src_dataset_id)
        clone_f = clone_pointclouds_with_annotations
    elif project_type == str(sly.ProjectType.POINT_CLOUD_EPISODES):
        if src_infos is None:
            src_infos = run_in_executor(api.pointcloud_episode.get_list, src_dataset_id)
        clone_f = clone_pointcloud_episodes_with_annotations
    elif project_type == str(sly.ProjectType.MESHES):
        if src_infos is None:
            src_infos = run_in_executor(api.mesh.get_list, src_dataset_id)
        clone_f = clone_meshes_with_annotations
    else:
        raise NotImplementedError(
            "Cloning for project type {} is not implemented".format(project_type)
        )

    dst_infos = clone_f(src_infos, dst_dataset_id, project_meta, options, progress_cb)
    logger.info(
        "Cloned %d items",
        len(dst_infos),
        extra={"src_dataset_id": src_dataset_id, "dst_dataset_id": dst_dataset_id},
    )
    if options.get(JSONKEYS.SAVE_IDS_TO_PROJECT_CUSTOM_DATA, False):
        with env_lock:
            sly.env.increment_upload_count(dst_dataset_id, len(dst_infos))
            sly.env.add_uploaded_ids_to_env(
                dst_dataset_id, [info.id for info in dst_infos]
            )
    return dst_infos


def create_dataset_recursively(
    project_type: sly.ProjectType,
    project_meta: sly.ProjectMeta,
    dataset_info: sly.DatasetInfo,
    children: Dict[sly.DatasetInfo, Dict],
    dst_project_id: int,
    dst_dataset_id: int,
    options: Dict,
    should_clone_items: bool = True,
    progress_cb=None,
) -> List[CreatedDataset]:
    logger.info(
        "Creating dataset and its children",
        extra={
            "dataset_name": dataset_info.name,
            "children": [child.name for child in children],
            "destination_dataset": dst_dataset_id,
        },
    )
    tasks_queue = Queue()
    local_executor = ThreadPoolExecutor()
    perserve_date = options.get(JSONKEYS.PRESERVE_SRC_DATE, False)

    def _create_rec(
        dataset_info: sly.DatasetInfo,
        children: Dict[sly.DatasetInfo, Dict],
        dst_parent_id: int,
    ) -> CreatedDataset:
        created_id = None
        created_dataset = None
        if dataset_info is not None:
            # dataset_info from tree doesn't include custom_data
            # so we need to get it from API using different method
            dataset_info = run_in_executor(api.dataset.get_info_by_id, dataset_info.id)
            if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_SKIP:
                existing = run_in_executor(
                    api.dataset.get_list, dst_project_id, parent_id=dst_parent_id
                )
                if any(ds.name == dataset_info.name for ds in existing):
                    logger.info(
                        "Dataset already exists",
                        extra={"dataset_name": dataset_info.name},
                    )
                    return CreatedDataset(
                        dataset_info, None, conflict_resolution_result="skipped"
                    )
            created_info = run_in_executor(
                api_utils.create_dataset,
                api,
                dst_project_id,
                dataset_info.name,
                dataset_info.description,
                custom_data=dataset_info.custom_data,
                change_name_if_conflict=True,
                parent_id=dst_parent_id,
                created_at=dataset_info.created_at if perserve_date else None,
                updated_at=dataset_info.updated_at if perserve_date else None,
                created_by=dataset_info.created_by if perserve_date else None,
            )

            created_id = created_info.id
            if should_clone_items:
                clone_items(
                    dataset_info.id,
                    created_id,
                    project_type,
                    project_meta,
                    options,
                    progress_cb,
                )
            if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_REPLACE:
                if created_info.name != dataset_info.name:
                    existing = run_in_executor(
                        api.dataset.get_info_by_name,
                        dst_project_id,
                        name=dataset_info.name,
                        parent_id=dst_dataset_id,
                    )
                    created_info = run_in_executor(
                        replace_dataset, existing, created_info
                    )
            # to update items count
            created_info = run_in_executor(api.dataset.get_info_by_id, created_id)
            conflict_resolution_result = "copied"
            if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_REPLACE:
                conflict_resolution_result = "replaced"
            elif created_info.name != dataset_info.name:
                conflict_resolution_result = "renamed"
            else:
                conflict_resolution_result = "copied"
            created_dataset = CreatedDataset(
                dataset_info,
                created_info,
                conflict_resolution_result=conflict_resolution_result,
            )
            if dataset_info.custom_data:
                run_in_executor(
                    api.dataset.update, created_id, custom_data=dataset_info.custom_data
                )
            logger.info(
                "Created Dataset",
                extra={
                    "dataset_id": created_id,
                    "dataset_name": created_info.name,
                    "items_count": created_info.items_count,
                },
            )

        if children is None:
            return created_dataset
        for child, subchildren in children.items():
            tasks_queue.put(
                local_executor.submit(_create_rec, child, subchildren, created_id)
            )
        return created_dataset

    def _consume():
        while not tasks_queue.empty():
            task = tasks_queue.get()
            results.append(task.result())

    results = [
        _create_rec(
            dataset_info,
            children,
            dst_dataset_id,
        )
    ]
    _consume()
    local_executor.shutdown()
    return results


def create_project(
    src_project_info: sly.ProjectInfo,
    dst_workspace_id: int,
    project_type: str,
    options: Dict,
) -> Tuple[sly.ProjectInfo, sly.ProjectMeta]:
    created_at = None
    created_by = None
    updated_at = None
    if options.get(JSONKEYS.PRESERVE_SRC_DATE, False):
        created_at = src_project_info.created_at
        created_by = src_project_info.created_by_id
        updated_at = src_project_info.updated_at
    dst_project_info = api_utils.create_project(
        api,
        dst_workspace_id,
        src_project_info.name,
        type=project_type,
        description=src_project_info.description,
        settings=src_project_info.settings,
        custom_data=src_project_info.custom_data,
        readme=src_project_info.readme,
        change_name_if_conflict=True,
        created_at=created_at,
        updated_at=updated_at,
        created_by=created_by,
    )
    logger.info(
        "Created project",
        extra={
            "project_id": dst_project_info.id,
            "project_name": dst_project_info.name,
        },
    )
    return dst_project_info


def merge_project_meta(src_project_id, dst_project_id):
    src_project_meta = sly.ProjectMeta.from_json(
        api.project.get_meta(src_project_id, True)
    )
    if src_project_id == dst_project_id:
        return src_project_meta
    dst_project_meta = sly.ProjectMeta.from_json(
        api.project.get_meta(dst_project_id, True)
    )
    changed = False
    for obj_class in src_project_meta.obj_classes:
        dst_obj_class: sly.ObjClass = dst_project_meta.obj_classes.get(obj_class.name)
        if dst_obj_class is None:
            dst_project_meta = dst_project_meta.add_obj_class(obj_class)
            logger.info(
                f"Added object class '{obj_class.name}' of type '{obj_class.geometry_type.name()}' to destination project"
            )
            changed = True
        elif (
            dst_obj_class.geometry_type != obj_class.geometry_type
            and dst_obj_class.geometry_type != sly.AnyGeometry
        ):
            if obj_class.geometry_type == sly.GraphNodes:
                raise ValueError(
                    f"Cannot merge {sly.GraphNodes.name()} with {dst_obj_class.geometry_type}"
                )
            api.object_class.update(dst_obj_class.sly_id, shape=sly.AnyGeometry.name())
            dst_obj_class = dst_obj_class.clone(geometry_type=sly.AnyGeometry)
            dst_project_meta = dst_project_meta.delete_obj_class(obj_class.name)
            dst_project_meta = dst_project_meta.add_obj_class(dst_obj_class)
            logger.info(
                f"Changed geometry type of object class '{obj_class.name}' to '{sly.AnyGeometry.name()}' in destination project"
            )
            changed = True
    for tag_meta in src_project_meta.tag_metas:
        dst_tag_meta = dst_project_meta.get_tag_meta(tag_meta.name)
        if dst_tag_meta is None:
            dst_project_meta = dst_project_meta.add_tag_meta(tag_meta)
            logger.info(
                f"Added tag '{tag_meta.name}' of type '{tag_meta.value_type}' to destination project"
            )
            changed = True
        elif dst_tag_meta.value_type != tag_meta.value_type:
            raise ValueError(
                f"Destination and source metas for tag '{tag_meta.name}' are incompatible: {dst_tag_meta.value_type} != {tag_meta.value_type}"
            )
        else:
            changes = {}
            # Check if values for "Single choice (One of)" are different
            if dst_tag_meta.possible_values != tag_meta.possible_values:
                all_possible_values = list(
                    set(dst_tag_meta.possible_values + tag_meta.possible_values)
                )
                changes["possible_values"] = all_possible_values
                changed = True
            # Check if "Applicable to" is different
            if (
                tag_meta.applicable_to != dst_tag_meta.applicable_to
                and dst_tag_meta.applicable_to != TagApplicableTo.ALL
            ):
                changes["applicable_to"] = TagApplicableTo.ALL
                changed = True
            # Check if "Target type" is different
            if (
                tag_meta.target_type != dst_tag_meta.target_type
                and dst_tag_meta.target_type != TagTargetType.ALL
            ):
                changes["target_type"] = TagTargetType.ALL
                changed = True
            # Check if "Classes" are different for "Applicable to" == "Objects only"
            if tag_meta.applicable_classes != dst_tag_meta.applicable_classes:
                if (
                    dst_tag_meta.applicable_to == TagApplicableTo.OBJECTS_ONLY
                    or changes.get("applicable_to") == TagApplicableTo.OBJECTS_ONLY
                ):
                    if tag_meta.applicable_classes == []:
                        changes["applicable_classes"] = []
                        changed = True
                    elif dst_tag_meta.applicable_classes != []:
                        all_applicable_classes = list(
                            set(
                                dst_tag_meta.applicable_classes
                                + tag_meta.applicable_classes
                            )
                        )
                        changes["applicable_classes"] = all_applicable_classes
                        changed = True

            if changes:
                dst_tag_meta = dst_tag_meta.clone(**changes)
                dst_project_meta = dst_project_meta.delete_tag_meta(tag_meta.name)
                dst_project_meta = dst_project_meta.add_tag_meta(dst_tag_meta)
                logger.info(
                    f"Changed tag '{tag_meta.name}' in destination project. Changes applied for: {', '.join(changes.keys())}"
                )
    if src_project_meta.project_settings != dst_project_meta.project_settings:
        new_settings = dst_project_meta.project_settings.clone(
            multiview_enabled=src_project_meta.project_settings.multiview_enabled,
            multiview_tag_name=src_project_meta.project_settings.multiview_tag_name,
            multiview_tag_id=src_project_meta.project_settings.multiview_tag_id,
            multiview_is_synced=src_project_meta.project_settings.multiview_is_synced,
            labeling_interface=src_project_meta.project_settings.labeling_interface,
        )
        dst_project_meta = dst_project_meta.clone(project_settings=new_settings)
        changed = True
        logger.info(
            "Updated project settings in destination project to match source project"
        )
    return (
        api.project.update_meta(dst_project_id, dst_project_meta)
        if changed
        else dst_project_meta
    )


def _find_tree(tree: Dict, src_dataset_ids: List[int]):
    if any(ds.id in src_dataset_ids for ds in tree):
        return {k: v for k, v in tree.items() if k.id in src_dataset_ids}
    for children in tree.values():
        found = _find_tree(children, src_dataset_ids)
        if found is not None:
            return found


def _count_items_in_tree(tree):
    if not tree:
        return 0
    count = 0
    for dataset, children in tree.items():
        count += dataset.items_count
        count += _count_items_in_tree(children)
    return count


def _get_all_parents(dataset: sly.DatasetInfo, dataset_infos: List[sly.DatasetInfo]):
    """
    This method returns only all parents of the dataset in the dataset_infos list.
    If stability and performance matter, it's better to use `get_parents_chain` (iterative version).
    It avoids deep recursion and doesn't risk stack overflow when datasets have a deep hierarchy.
    """
    if dataset.parent_id is None:
        return []
    for dataset_info in dataset_infos:
        if dataset_info.id == dataset.parent_id:
            return [dataset_info] + _get_all_parents(dataset_info, dataset_infos)
    return []


def flatten_tree(tree: Dict):
    result = []

    def _dfs(tree: Dict):
        for ds, children in tree.items():
            result.append(ds)
            _dfs(children)

    _dfs(tree)
    return result


def flatten_tree_sorted_name(tree: Dict):
    """Flatten tree and sort datasets by name"""
    result = []

    def _dfs(tree: Dict):
        for ds in sorted(tree.keys(), key=lambda obj: obj.name):
            children = tree[ds]
            result.append(ds)
            _dfs(children)

    _dfs(tree)
    return result


def flatten_tree_by_map(tree: Dict, map: Dict):
    """
    Flatten tree and sort datasets by name using map to get dataset info.
    Map must be {dataset_id: dataset_info}.
    """
    result = []

    def _dfs(tree: Dict):
        for ds in sorted(tree.keys(), key=lambda obj: map[obj].name):
            children = tree[ds]
            result.append(map[ds])
            _dfs(children)

    _dfs(tree)
    return result


def tree_from_list(datasets: List[sly.DatasetInfo]) -> Dict[int, Dict]:
    """
    Build tree from list of datasets using parent_id form dataset info
    All datasets must belong to the same project.
    """
    parent_map = {}
    ds_ids = [ds.id for ds in datasets]
    # Grouping datasets by parent_id
    for dataset in datasets:
        parent_map.setdefault(dataset.parent_id, []).append(dataset)

    def build_tree(parent_id: int) -> Dict[int, Dict]:
        return {
            dataset.id: build_tree(dataset.id)
            for dataset in parent_map.get(parent_id, [])
        }

    # Find root nodes (datasets whose parent_id is not in the list of ids)
    root_nodes = [dataset for dataset in datasets if dataset.parent_id not in ds_ids]

    # Build the tree starting from root nodes
    tree = {}
    for root in root_nodes:
        tree[root.id] = build_tree(root.id)

    return tree


def find_children_in_tree(tree: Dict, parent_id: int):
    return [ds for ds in flatten_tree(tree) if ds.parent_id == parent_id]


def replace_project(
    src_project_info: sly.ProjectInfo, dst_project_info: sly.ProjectInfo
):
    """Remove src_rpoject_info and change name of dst_project_info to src_project_info.name"""
    api.project.update(src_project_info.id, name=src_project_info.name + "__to_remove")
    api.project.remove(src_project_info.id)
    return api.project.update(dst_project_info.id, name=src_project_info.name)


def replace_dataset(
    src_dataset_info: sly.DatasetInfo, dst_dataset_info: sly.DatasetInfo
):
    """Remove src_dataset_info and change name of dst_dataset_info to src_dataset_info.name"""
    api.dataset.update(src_dataset_info.id, name=src_dataset_info.name + "__to_remove")
    api.dataset.remove(src_dataset_info.id)
    return api.dataset.update(
        dst_dataset_info.id,
        name=src_dataset_info.name,
        custom_data=src_dataset_info.custom_data,
    )


def run_in_executor(func, *args, **kwargs):
    return executor.submit(func, *args, **kwargs).result()


def copy_project_with_replace(
    src_project_info: sly.ProjectInfo,
    dst_workspace_id: int,
    dst_project_id: int,
    dst_dataset_id: int,
    options: Dict,
    progress_cb=None,
    existing_projects=None,
    datasets_tree=None,
    project_meta: Optional[sly.ProjectMeta] = None,
) -> List[CreatedDataset]:
    if dst_project_id is None and dst_workspace_id == src_project_info.workspace_id:
        logger.warning(
            "Copying project to the same workspace with replace. Skipping",
            extra={"project_id": src_project_info.id},
        )
        progress_cb(src_project_info.items_count)
        return []
    perserve_date = options.get(JSONKEYS.PRESERVE_SRC_DATE, False)
    project_type = src_project_info.type
    created_datasets: List[CreatedDataset] = []
    if datasets_tree is None:
        datasets_tree = run_in_executor(api.dataset.get_tree, src_project_info.id)
    if dst_project_id is not None:
        # copy project to existing project or existing dataset
        if project_meta is None:
            project_meta = merge_project_meta(src_project_info.id, dst_project_id)
        created_dataset = run_in_executor(
            api_utils.create_dataset,
            api,
            dst_project_id,
            src_project_info.name,
            src_project_info.description,
            change_name_if_conflict=True,
            parent_id=dst_dataset_id,
            created_at=src_project_info.created_at if perserve_date else None,
            updated_at=src_project_info.updated_at if perserve_date else None,
            created_by=src_project_info.created_by_id if perserve_date else None,
        )
        existing_datasets = find_children_in_tree(
            datasets_tree, parent_id=dst_dataset_id
        )
        created_datasets.append(
            CreatedDataset(
                src_project_info, created_dataset, conflict_resolution_result="copied"
            )
        )
        for ds, children in datasets_tree.items():
            created_datasets.extend(
                create_dataset_recursively(
                    project_type=project_type,
                    project_meta=project_meta,
                    dataset_info=ds,
                    children=children,
                    dst_project_id=dst_project_id,
                    dst_dataset_id=created_dataset.id,
                    options=options,
                    progress_cb=progress_cb,
                )
            )
        if src_project_info.name in [ds.name for ds in existing_datasets]:
            existing = [
                ds for ds in existing_datasets if ds.name == src_project_info.name
            ][0]
            run_in_executor(replace_dataset, existing, created_dataset)
            created_datasets[0].conflict_resolution_result = "replaced"
    else:
        if existing_projects is None:
            existing_projects = run_in_executor(api.project.get_list, dst_workspace_id)
        created_project = run_in_executor(
            create_project,
            src_project_info,
            dst_workspace_id,
            project_type=project_type,
            options=options,
        )
        project_meta = run_in_executor(api.project.get_meta, src_project_info.id, True)
        project_meta = sly.ProjectMeta.from_json(project_meta)
        run_in_executor(api.project.update_meta, created_project.id, project_meta)
        for ds, children in datasets_tree.items():
            created_datasets.extend(
                create_dataset_recursively(
                    project_type=project_type,
                    project_meta=project_meta,
                    dataset_info=ds,
                    children=children,
                    dst_project_id=created_project.id,
                    dst_dataset_id=None,
                    options=options,
                    progress_cb=progress_cb,
                )
            )
        if src_project_info.name in [pr.name for pr in existing_projects]:
            existing = [
                pr for pr in existing_projects if pr.name == src_project_info.name
            ][0]
            logger.info(
                "Replacing project",
                extra={
                    "existing_project_id": existing.id,
                    "new_project_id": created_project.id,
                },
            )
            run_in_executor(replace_project, existing, created_project)
    return created_datasets


def copy_project_with_skip(
    src_project_info: sly.ProjectInfo,
    dst_workspace_id: int,
    dst_project_id: int,
    dst_dataset_id: int,
    options: Dict,
    progress_cb=None,
    existing_projects=None,
    datasets_tree=None,
    project_meta: Optional[sly.ProjectMeta] = None,
):
    perserve_date = options.get(JSONKEYS.PRESERVE_SRC_DATE, False)
    project_type = src_project_info.type
    created_datasets = []
    if dst_project_id is not None:
        if datasets_tree is None:
            datasets_tree = run_in_executor(api.dataset.get_tree, dst_project_id)
        existing_datasets = find_children_in_tree(
            datasets_tree, parent_id=dst_dataset_id
        )
        if src_project_info.name in [ds.name for ds in existing_datasets]:
            progress_cb(src_project_info.items_count)
            logger.info(
                "Dataset with the same name already exists. Skipping",
                extra={
                    "project_name": src_project_info.name,
                    "existing_datasets": [ds.name for ds in existing_datasets],
                },
            )
            return []
        if project_meta is None:
            project_meta = run_in_executor(
                merge_project_meta, src_project_info.id, dst_project_id
            )
        created_dataset = run_in_executor(
            api_utils.create_dataset,
            api,
            dst_project_id,
            src_project_info.name,
            src_project_info.description,
            change_name_if_conflict=True,
            parent_id=dst_dataset_id,
            created_at=src_project_info.created_at if perserve_date else None,
            updated_at=src_project_info.updated_at if perserve_date else None,
            created_by=src_project_info.created_by_id if perserve_date else None,
        )
        conflict_resolution_result = "copied"
        if created_dataset.name != src_project_info.name:
            conflict_resolution_result = "renamed"
        else:
            conflict_resolution_result = "copied"
        created_datasets.append(
            CreatedDataset(
                src_project_info,
                created_dataset,
                conflict_resolution_result=conflict_resolution_result,
            )
        )
        for ds, children in datasets_tree.items():
            created_datasets.extend(
                create_dataset_recursively(
                    project_type=project_type,
                    project_meta=project_meta,
                    dataset_info=ds,
                    children=children,
                    dst_project_id=dst_project_id,
                    dst_dataset_id=created_dataset.id,
                    options=options,
                    progress_cb=progress_cb,
                )
            )
    else:
        if src_project_info.name in [pr.name for pr in existing_projects]:
            progress_cb(src_project_info.items_count)
            logger.info("Project with the same name already exists. Skipping")
            return []
        created_project = run_in_executor(
            create_project,
            src_project_info,
            dst_workspace_id,
            project_type=project_type,
            options=options,
        )
        project_meta = run_in_executor(api.project.get_meta, src_project_info.id, True)
        project_meta = sly.ProjectMeta.from_json(project_meta)
        run_in_executor(api.project.update_meta, created_project.id, project_meta)
        if datasets_tree is None:
            datasets_tree = run_in_executor(api.dataset.get_tree, src_project_info.id)
        for ds, children in datasets_tree.items():
            created_datasets.extend(
                create_dataset_recursively(
                    project_type=project_type,
                    project_meta=project_meta,
                    dataset_info=ds,
                    children=children,
                    dst_project_id=created_project.id,
                    dst_dataset_id=None,
                    options=options,
                    progress_cb=progress_cb,
                )
            )
    return created_datasets


def copy_project(
    src_project_info: sly.ProjectInfo,
    dst_workspace_id: int,
    dst_project_id: int,
    dst_dataset_id: int,
    options: Dict,
    progress_cb=None,
    existing_projects=None,
    datasets_tree=None,
    project_meta: Optional[sly.ProjectMeta] = None,
) -> List[CreatedDataset]:
    if dst_project_id is not None:
        assign_workflow(src_project_info.id, dst_project_id)
    if datasets_tree is None:
        datasets_tree = run_in_executor(api.dataset.get_tree, src_project_info.id)
    if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_REPLACE:
        return copy_project_with_replace(
            src_project_info,
            dst_workspace_id,
            dst_project_id,
            dst_dataset_id,
            options,
            progress_cb,
            existing_projects,
            datasets_tree,
            project_meta,
        )
    if options[JSONKEYS.CONFLICT_RESOLUTION_MODE] == JSONKEYS.CONFLICT_SKIP:
        return copy_project_with_skip(
            src_project_info,
            dst_workspace_id,
            dst_project_id,
            dst_dataset_id,
            options,
            progress_cb,
            existing_projects,
            datasets_tree,
            project_meta,
        )
    perserve_date = options.get(JSONKEYS.PRESERVE_SRC_DATE, False)
    project_type = src_project_info.type
    created_datasets = []
    if dst_project_id is not None:
        if project_meta is None:
            project_meta = run_in_executor(
                merge_project_meta, src_project_info.id, dst_project_id
            )
        created_dataset = run_in_executor(
            api_utils.create_dataset,
            api,
            dst_project_id,
            src_project_info.name,
            src_project_info.description,
            change_name_if_conflict=True,
            parent_id=dst_dataset_id,
            created_at=src_project_info.created_at if perserve_date else None,
            updated_at=src_project_info.updated_at if perserve_date else None,
            created_by=src_project_info.created_by_id if perserve_date else None,
        )
        conflict_resolution_result = (
            "copied" if created_dataset.name == src_project_info.name else "renamed"
        )
        created_datasets.append(
            CreatedDataset(
                src_project_info,
                created_dataset,
                conflict_resolution_result=conflict_resolution_result,
            )
        )
        for ds, children in datasets_tree.items():
            created_datasets.extend(
                create_dataset_recursively(
                    project_type=project_type,
                    project_meta=project_meta,
                    dataset_info=ds,
                    children=children,
                    dst_project_id=dst_project_id,
                    dst_dataset_id=created_dataset.id,
                    options=options,
                    progress_cb=progress_cb,
                )
            )
    else:
        created_project = run_in_executor(
            create_project,
            src_project_info,
            dst_workspace_id,
            project_type=project_type,
            options=options,
        )
        project_meta = run_in_executor(api.project.get_meta, src_project_info.id, True)
        project_meta = sly.ProjectMeta.from_json(project_meta)
        run_in_executor(api.project.update_meta, created_project.id, project_meta)
        datasets_tree = run_in_executor(api.dataset.get_tree, src_project_info.id)
        for ds, children in datasets_tree.items():
            created_datasets.extend(
                create_dataset_recursively(
                    project_type=project_type,
                    project_meta=project_meta,
                    dataset_info=ds,
                    children=children,
                    dst_project_id=created_project.id,
                    dst_dataset_id=None,
                    options=options,
                    progress_cb=progress_cb,
                )
            )
    return created_datasets


def move_project(
    src_project_info: sly.ProjectInfo,
    dst_workspace_id: int,
    dst_project_id: int,
    dst_dataset_id: int,
    options: Dict,
    progress_cb=None,
    existing_projects=None,
    project_meta: Optional[sly.ProjectMeta] = None,
) -> List[CreatedDataset]:
    if dst_project_id is not None:
        assign_workflow(src_project_info.id, dst_project_id)
    global cancel_deletion
    if dst_project_id is None and src_project_info.workspace_id == dst_workspace_id:
        logger.warning(
            "Moving project to the same workspace. Skipping",
            extra={"project_id": src_project_info.id},
        )
        progress_cb(src_project_info.items_count)
        return []
    datasets_tree = run_in_executor(api.dataset.get_tree, src_project_info.id)
    created_datasets = copy_project(
        src_project_info=src_project_info,
        dst_workspace_id=dst_workspace_id,
        dst_project_id=dst_project_id,
        dst_dataset_id=dst_dataset_id,
        options=options,
        progress_cb=progress_cb,
        existing_projects=existing_projects,
        datasets_tree=datasets_tree,
        project_meta=project_meta,
    )
    if dst_project_id == src_project_info.id or dst_dataset_id in [
        ds.id for ds in flatten_tree(datasets_tree)
    ]:
        logger.warning(
            "Moving project to itself. Skipping deletion",
            extra={"project_id": dst_project_id},
        )
        return created_datasets
    if len(created_datasets) == 0:
        logger.info(
            "No datasets created. Skipping deletion",
            extra={"project_id": src_project_info.id},
        )
        return []

    if cancel_deletion:
        logger.info(
            "The source project will not be removed because some of its entities cannot be moved.",
            extra={"project_id": src_project_info.id},
        )
    else:
        logger.info(
            "Removing source project", extra={"project_id": src_project_info.id}
        )
        run_in_executor(api.project.remove, src_project_info.id)
    cancel_deletion = False
    return created_datasets


def copy_dataset_tree(
    datasets_tree: Dict,
    project_type: str,
    project_meta: sly.ProjectMeta,
    dst_project_id: int,
    dst_dataset_id: int,
    options: Dict,
    progress_cb=None,
) -> List[CreatedDataset]:
    created_datasets = []
    with sly.ApiContext(api, project_meta=project_meta):
        with ThreadPoolExecutor() as ds_executor:
            tasks = []
            for dataset, children in datasets_tree.items():
                tasks.append(
                    ds_executor.submit(
                        create_dataset_recursively,
                        project_type,
                        project_meta,
                        dataset,
                        children,
                        dst_project_id,
                        dst_dataset_id,
                        options,
                        progress_cb=progress_cb,
                    )
                )
            for task in as_completed(tasks):
                created_datasets.extend(task.result())
    return created_datasets


def move_datasets_tree(
    datasets_tree: Dict,
    project_type: str,
    project_meta: sly.ProjectMeta,
    dst_project_id: int,
    dst_dataset_id: int,
    options: Dict,
    progress_cb=None,
):
    global cancel_deletion

    creted_datasets = copy_dataset_tree(
        datasets_tree,
        project_type,
        project_meta,
        dst_project_id,
        dst_dataset_id,
        options,
        progress_cb,
    )
    if dst_dataset_id in [ds.id for ds in flatten_tree(datasets_tree)]:
        logger.warning(
            "Moving dataset to itself. Skipping deletion",
            extra={"dataset_id": dst_dataset_id},
        )
        return creted_datasets
    if len(creted_datasets) == 0:
        logger.info(
            "No datasets created. Skipping deletion",
            extra={"dataset_id": dst_dataset_id},
        )
        return []
    # remove only top level datasets, for which a copy was created
    srs_datasets_ids = [ds.id for ds in datasets_tree]
    datasets_to_remove = [
        ds.src
        for ds in creted_datasets
        if ds.dst_dataset is not None and ds.src.id in srs_datasets_ids
    ]
    if len(datasets_to_remove) == 0:
        logger.info("No datasets to remove", extra={"dataset_id": dst_dataset_id})
        return creted_datasets

    if cancel_deletion:
        logger.info(
            "The source datasets will not be removed because some of its entities cannot be moved.",
            extra={"dataset_id": dst_dataset_id},
        )
    else:
        logger.info(
            "Removing source datasets",
            extra={"dataset_ids": [ds.id for ds in datasets_to_remove]},
        )
        run_in_executor(api.dataset.remove_batch, [ds.id for ds in datasets_to_remove])
    cancel_deletion = False
    return creted_datasets


def get_item_infos(
    dataset_id: int,
    item_ids: List[int] = None,
    project_type: str = sly.ProjectType.IMAGES,
):
    filters = None
    if item_ids is not None:
        filters = [{"field": "id", "operator": "in", "value": item_ids}]
    if project_type == str(sly.ProjectType.IMAGES):
        return api_utils.images_get_list(api, dataset_id, item_ids)
    if project_type == str(sly.ProjectType.VIDEOS):
        if item_ids is None:
            return api.video.get_list(dataset_id)
        elif dataset_id is None:
            return [api.video.get_info_by_id(item_id) for item_id in item_ids]
        return api.video.get_info_by_id_batch(item_ids)
    if project_type == str(sly.ProjectType.VOLUMES):
        if dataset_id is None:
            return [api.volume.get_info_by_id(item_id) for item_id in item_ids]
        return api.volume.get_list(dataset_id, filters)
    if project_type == str(sly.ProjectType.POINT_CLOUDS):
        if dataset_id is None:
            return [api.pointcloud.get_info_by_id(item_id) for item_id in item_ids]
        return api.pointcloud.get_list(dataset_id, filters)
    if project_type == str(sly.ProjectType.POINT_CLOUD_EPISODES):
        if dataset_id is None:
            return [api.pointcloud_episode.get_info_by_id(item_id) for item_id in item_ids]
        return api.pointcloud_episode.get_list(dataset_id, filters)
    if project_type == str(sly.ProjectType.MESHES):
        if dataset_id is None:
            return [api.mesh.get_info_by_id(item_id) for item_id in item_ids]
        return api.mesh.get_list(dataset_id, filters=filters)
    else:
        raise ValueError("Unknown item type")


def copy_items_to_dataset(
    items: List[Dict],
    project_type: str,
    src_dataset_id: int,
    dst_dataset_id: int,
    project_meta: sly.ProjectMeta,
    options: Dict,
    progress_cb=None,
):
    item_ids = [item[JSONKEYS.ID] for item in items]
    item_infos = get_item_infos(src_dataset_id, item_ids, project_type)
    created_item_infos = clone_items(
        src_dataset_id,
        dst_dataset_id,
        project_type=project_type,
        project_meta=project_meta,
        options=options,
        progress_cb=progress_cb,
        src_infos=item_infos,
    )
    return created_item_infos


ITEM_REMOVE_BATCH_BY_PROJECT_TYPE = {
    str(sly.ProjectType.IMAGES): lambda ids: api.image.remove_batch(ids),
    str(sly.ProjectType.VIDEOS): lambda ids: api.video.remove_batch(ids),
    str(sly.ProjectType.VOLUMES): lambda ids: api.volume.remove_batch(ids),
    str(sly.ProjectType.POINT_CLOUDS): lambda ids: api.image.remove_batch(ids),
}


def delete_items(item_infos: List, project_type: str = str(sly.ProjectType.IMAGES)):
    if len(item_infos) == 0:
        return
    item_ids = [info.id for info in item_infos]
    remove_batch = ITEM_REMOVE_BATCH_BY_PROJECT_TYPE.get(project_type)
    if remove_batch is None:
        raise NotImplementedError(
            f"Deleting items of project type {project_type!r} is not implemented"
        )
    remove_batch(item_ids)


def move_items_to_dataset(
    items: List[Dict],
    project_type: str,
    src_dataset_id: int,
    dst_dataset_id: int,
    project_meta: sly.ProjectMeta,
    options: Dict,
    progress_cb=None,
):
    global cancel_deletion

    item_ids = [item[JSONKEYS.ID] for item in items]
    item_infos = get_item_infos(src_dataset_id, item_ids, project_type)
    created_item_infos = clone_items(
        src_dataset_id,
        dst_dataset_id,
        project_type=project_type,
        project_meta=project_meta,
        options=options,
        progress_cb=progress_cb,
        src_infos=item_infos,
    )
    if cancel_deletion or len(created_item_infos) < len(item_infos):
        logger.info(
            "Some items were not moved. Skipping deletion of source items",
            extra={"dataset_id": dst_dataset_id},
        )
    else:
        delete_items(item_infos, project_type)
    cancel_deletion = False
    return created_item_infos


def disambiguate_collection_names(item_infos: List[Any]) -> List[Any]:
    """Rename items whose names repeat within the flat collection list.

    A collection can contain same-named items (image, video, or volume) from
    different datasets. Every item involved in a name conflict gets its
    source dataset ID appended to the name, so the origin of each copy stays
    visible in the destination.
    """
    progress = sly.Progress(
        message="Checking for duplicate names", total_cnt=len(item_infos)
    )
    name_counts = defaultdict(int)
    for info in item_infos:
        name_counts[info.name] += 1
    used_names = {info.name for info in item_infos}
    result = []
    for info in item_infos:
        if name_counts[info.name] < 2:
            result.append(info)
            progress.iter_done_report()
            continue
        if "." in info.name:
            stem, ext = info.name.rsplit(".", 1)
            new_name = f"{stem}_{info.dataset_id}.{ext}"
        else:
            new_name = f"{info.name}_{info.dataset_id}"
        new_name = generate_free_name(
            used_names, new_name, with_ext=True, extend_used_names=True
        )
        logger.info(
            "Duplicate item name in collection, renaming",
            extra={
                "item_id": info.id,
                "old_name": info.name,
                "new_name": new_name,
                "src_dataset_id": info.dataset_id,
            },
        )
        result.append(info._replace(name=new_name))
        progress.iter_done_report()
    return result


def copy_collection_items_to_dataset(
    items: List[Dict],
    project_type: str,
    dst_dataset_id: int,
    project_meta: sly.ProjectMeta,
    options: Dict,
    progress_cb=None,
    src_infos: Optional[List[Any]] = None,
):
    if src_infos is None:
        item_ids = [item[JSONKEYS.ID] for item in items]
        src_infos = get_item_infos(None, item_ids, project_type)
    item_infos = disambiguate_collection_names(src_infos)
    created_item_infos = clone_items(
        None,
        dst_dataset_id,
        project_type=project_type,
        project_meta=project_meta,
        options=options,
        progress_cb=progress_cb,
        src_infos=item_infos,
    )
    return created_item_infos


def move_collection_items_to_dataset(
    items: List[Dict],
    project_type: str,
    dst_dataset_id: int,
    project_meta: sly.ProjectMeta,
    options: Dict,
    progress_cb=None,
    src_infos: Optional[List[Any]] = None,
):
    global cancel_deletion

    if src_infos is None:
        item_ids = [item[JSONKEYS.ID] for item in items]
        src_infos = get_item_infos(None, item_ids, project_type)
    item_infos = disambiguate_collection_names(src_infos)
    created_item_infos = clone_items(
        None,
        dst_dataset_id,
        project_type=project_type,
        project_meta=project_meta,
        options=options,
        progress_cb=progress_cb,
        src_infos=item_infos,
    )
    if cancel_deletion or len(created_item_infos) < len(item_infos):
        logger.info(
            "Some items were not moved. Skipping deletion of source items",
            extra={"dataset_id": dst_dataset_id},
        )
    else:
        delete_items(item_infos, project_type)
    cancel_deletion = False
    return created_item_infos


# auto-created filter collections are named like "Filtered entities 2026-07-03T14-31-57-501Z"
FILTERED_COLLECTION_PATTERN = re.compile(
    r"^Filtered entities \d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}-\d{3}Z"
)


def rename_filtered_collection(collection_info) -> None:
    """Rename an auto-created filter collection to reflect the task that processed it."""
    if not FILTERED_COLLECTION_PATTERN.match(collection_info.name):
        return
    task_id = sly.env.task_id(raise_not_found=False)
    if task_id is None:
        return
    new_name = f"Data Commander (Task {task_id})"
    try:
        api.entities_collection.update(collection_info.id, name=new_name)
        logger.info(
            "Collection renamed",
            extra={
                "collection_id": collection_info.id,
                "old_name": collection_info.name,
                "new_name": new_name,
            },
        )
    except Exception as e:
        logger.warning(
            "Failed to rename collection: %s",
            repr(e),
            extra={"collection_id": collection_info.id},
        )


# entities collections only exist for these project types (server-enforced)
COLLECTION_ITEM_TYPE_BY_PROJECT_TYPE = {
    str(sly.ProjectType.IMAGES): JSONKEYS.IMAGE,
    str(sly.ProjectType.VIDEOS): JSONKEYS.VIDEO,
    str(sly.ProjectType.VOLUMES): JSONKEYS.VOLUME,
}


def resolve_collection_items(
    collection_items: List[Dict],
) -> Tuple[List[Dict], Optional[int], Dict[int, Any]]:
    """Expand collection items into a flat list of items (image, video, or volume).

    Returns the resolved items, the project ID of the last resolved collection
    (used as a fallback when the source project is not set in the state), and
    the already-fetched info (ImageInfo/VideoInfo/VolumeInfo) per item ID —
    reused later to clone items without fetching the same data from the API
    a second time.
    """
    resolved_items = []
    item_infos_by_id = {}
    collection_project_id = None
    for item in collection_items:
        collection_id = item[JSONKEYS.ID]
        collection_info = api.entities_collection.get_info_by_id(collection_id)
        if collection_info is None:
            raise ValueError(f"Collection with id={collection_id} not found")
        rename_filtered_collection(collection_info)
        collection_project_id = collection_info.project_id
        collection_type = (
            CollectionTypeFilter.AI_SEARCH
            if collection_info.type == CollectionType.AI_SEARCH
            else CollectionTypeFilter.DEFAULT
        )
        project_type = api.project.get_info_by_id(
            collection_info.project_id, raise_error=True
        ).type
        item_type = COLLECTION_ITEM_TYPE_BY_PROJECT_TYPE.get(project_type)
        if item_type is None:
            raise NotImplementedError(
                f"Collections are not supported for project type {project_type!r}"
            )
        collection_infos = api.entities_collection.get_items(
            collection_id, collection_type, collection_info.project_id
        )
        logger.info(
            "Resolved collection into %d items",
            len(collection_infos),
            extra={"collection_id": collection_id, "project_type": project_type},
        )
        for info in collection_infos:
            if info.id not in item_infos_by_id:
                item_infos_by_id[info.id] = info
                resolved_items.append({JSONKEYS.ID: info.id, JSONKEYS.TYPE: item_type})
    return resolved_items, collection_project_id, item_infos_by_id


def copy_or_move(state: Dict, move: bool = False):
    source = state[JSONKEYS.SOURCE]
    destination = state[JSONKEYS.DESTINATION]
    options = {
        **state[JSONKEYS.OPTIONS],
        JSONKEYS.TRANSFER_MODE: JSONKEYS.ACTION_MOVE if move else JSONKEYS.ACTION_COPY,
    }
    items = state[JSONKEYS.ITEMS]

    src_team_id = source[JSONKEYS.TEAM][JSONKEYS.ID]
    src_workspace_id = source.get(JSONKEYS.WORKSPACE, {}).get(JSONKEYS.ID, None)
    src_project_id = source.get(JSONKEYS.PROJECT, {}).get(JSONKEYS.ID, None)
    src_dataset_id = source.get(JSONKEYS.DATASET, {}).get(JSONKEYS.ID, None)

    dst_team_id = destination[JSONKEYS.TEAM][JSONKEYS.ID]
    dst_workspace_id = destination.get(JSONKEYS.WORKSPACE, {}).get(JSONKEYS.ID, None)
    dst_project_id = destination.get(JSONKEYS.PROJECT, {}).get(JSONKEYS.ID, None)
    dst_dataset_id = destination.get(JSONKEYS.DATASET, {}).get(JSONKEYS.ID, None)

    if len(items) == 0:
        raise ValueError("Items list is empty")

    progress = sly.Progress(message="Cloning items", total_cnt=1)

    def _progress_cb(n=1):
        if not n:
            return
        progress.iters_done_report(n)

    project_items = [item for item in items if item[JSONKEYS.TYPE] == JSONKEYS.PROJECT]
    dataset_items = [item for item in items if item[JSONKEYS.TYPE] == JSONKEYS.DATASET]
    image_items = [item for item in items if item[JSONKEYS.TYPE] == JSONKEYS.IMAGE]
    collection_items = [
        item for item in items if item[JSONKEYS.TYPE] == JSONKEYS.COLLECTION
    ]

    collection_image_items = []
    collection_src_infos = []
    if len(collection_items) > 0:
        collection_image_items, collection_project_id, collection_image_infos_by_id = (
            resolve_collection_items(collection_items)
        )
        if src_project_id is None:
            src_project_id = collection_project_id
        explicit_image_ids = {item[JSONKEYS.ID] for item in image_items}
        collection_image_items = [
            item
            for item in collection_image_items
            if item[JSONKEYS.ID] not in explicit_image_ids
        ]
        # reuse the ImageInfo already fetched while resolving the collection
        # instead of fetching the same images again right before cloning
        collection_src_infos = [
            collection_image_infos_by_id[item[JSONKEYS.ID]]
            for item in collection_image_items
        ]

    items_to_create = 0
    src_project_infos: Dict[int, sly.ProjectInfo] = {}
    for item in project_items:
        project_id = item[JSONKEYS.ID]
        project_info = api.project.get_info_by_id(project_id, raise_error=True)
        src_project_infos[project_id] = project_info
        if project_info.items_count is not None:
            items_to_create += project_info.items_count
    existing_projects = None
    if (
        len(project_items) > 0
        and options[JSONKEYS.CONFLICT_RESOLUTION_MODE] != JSONKEYS.CONFLICT_RENAME
    ):
        existing_projects = api.project.get_list(dst_workspace_id)

    project_meta = None
    datasets_tree = None
    if len(dataset_items) > 0:
        src_project_infos.setdefault(
            src_project_id, api.project.get_info_by_id(src_project_id, raise_error=True)
        )
        src_dataset_ids = [item[JSONKEYS.ID] for item in dataset_items]
        datasets_tree = api.dataset.get_tree(src_project_id)
        existing_dataset_ids = {ds.id for ds in flatten_tree(datasets_tree)}
        missing_dataset_ids = [
            ds_id for ds_id in src_dataset_ids if ds_id not in existing_dataset_ids
        ]
        if len(missing_dataset_ids) > 0:
            # e.g. the same move was started twice and the first run already moved them
            logger.warning(
                "%d of %d selected datasets no longer exist in the source project "
                "(already moved or deleted) and will be skipped: %s",
                len(missing_dataset_ids),
                len(src_dataset_ids),
                missing_dataset_ids,
                extra={"project_id": src_project_id, "dataset_ids": missing_dataset_ids},
            )
        datasets_tree = _find_tree(datasets_tree, src_dataset_ids)
        if not datasets_tree:
            datasets_tree = None
            dataset_items = []
        else:
            items_to_create += _count_items_in_tree(datasets_tree)
            project_meta = merge_project_meta(src_project_id, dst_project_id)
        if (
            len(dataset_items) == 0
            and len(project_items) == 0
            and len(image_items) == 0
            and len(collection_image_items) == 0
        ):
            logger.warning(
                "Nothing to %s: none of the selected datasets exist in the source project",
                options[JSONKEYS.TRANSFER_MODE],
                extra={"project_id": src_project_id, "dataset_ids": src_dataset_ids},
            )
            return

    if len(image_items) > 0 or len(collection_image_items) > 0:
        src_project_infos.setdefault(
            src_project_id, api.project.get_info_by_id(src_project_id, raise_error=True)
        )
        items_to_create += len(image_items) + len(collection_image_items)
        if project_meta is None:
            project_meta = merge_project_meta(src_project_id, dst_project_id)

    progress.total = items_to_create
    progress.report_progress()
    logger.info("Total items: %d", items_to_create)

    if len(project_items) > 0:
        f = move_project if move else copy_project
        project_metas: Dict[int, sly.ProjectMeta] = {}
        if dst_project_id is not None:
            # updating a project meta disables every class and tag missing from it,
            # so merge the metas one by one before the parallel copy starts
            for item in project_items:
                merged = merge_project_meta(item[JSONKEYS.ID], dst_project_id)
                project_metas[item[JSONKEYS.ID]] = merged
            # every copy gets the final classes and tags, but keeps its own project settings:
            # the labeling interface decides how video annotations are uploaded
            project_metas = {
                project_id: merged.clone(project_settings=meta.project_settings)
                for project_id, meta in project_metas.items()
            }
        with ThreadPoolExecutor() as local_executor:
            tasks = []
            for item in project_items:
                item_project_info = src_project_infos[item[JSONKEYS.ID]]
                tasks.append(
                    local_executor.submit(
                        f,
                        src_project_info=item_project_info,
                        dst_workspace_id=dst_workspace_id,
                        dst_project_id=dst_project_id,
                        dst_dataset_id=dst_dataset_id,
                        options=options,
                        progress_cb=_progress_cb,
                        existing_projects=existing_projects,
                        project_meta=project_metas.get(item[JSONKEYS.ID]),
                    )
                )
            for task in as_completed(tasks):
                task.result()
    if len(dataset_items) > 0:
        project_type = src_project_infos[src_project_id].type
        assign_workflow(src_project_id, dst_project_id)
        if move:
            move_datasets_tree(
                datasets_tree,
                project_type=project_type,
                project_meta=project_meta,
                dst_project_id=dst_project_id,
                dst_dataset_id=dst_dataset_id,
                options=options,
                progress_cb=_progress_cb,
            )
        else:
            copy_dataset_tree(
                datasets_tree,
                project_type=project_type,
                project_meta=project_meta,
                dst_project_id=dst_project_id,
                dst_dataset_id=dst_dataset_id,
                options=options,
                progress_cb=_progress_cb,
            )
    if len(collection_image_items) > 0:
        assign_workflow(src_project_id, dst_project_id)
        project_type = src_project_infos[src_project_id].type
        if move:
            move_collection_items_to_dataset(
                collection_image_items,
                project_type,
                dst_dataset_id,
                project_meta,
                options,
                _progress_cb,
                src_infos=collection_src_infos,
            )
        else:
            copy_collection_items_to_dataset(
                collection_image_items,
                project_type,
                dst_dataset_id,
                project_meta,
                options,
                _progress_cb,
                src_infos=collection_src_infos,
            )
    if len(image_items) > 0:
        assign_workflow(src_project_id, dst_project_id)
        project_type = src_project_infos[src_project_id].type
        if move:
            if src_dataset_id == dst_dataset_id:
                return
            move_items_to_dataset(
                image_items,
                project_type,
                src_dataset_id,
                dst_dataset_id,
                project_meta,
                options,
                _progress_cb,
            )
        else:
            copy_items_to_dataset(
                image_items,
                project_type,
                src_dataset_id,
                dst_dataset_id,
                project_meta,
                options,
                _progress_cb,
            )


def get_or_create_dataset_in_dst(
    src_dataset_info: sly.DatasetInfo,
    src_datasets: List[sly.DatasetInfo],
    dst_project_id: int,
    dst_datasets: List[sly.DatasetInfo],
):
    def find_dataset(name, parent_id, datasets):
        for ds in datasets:
            if ds.name == name and ds.parent_id == parent_id:
                return ds
        return None

    def ensure_dataset_exists(name, parent_id):
        existing = find_dataset(name, parent_id, dst_datasets)
        if existing:
            return existing

        created = api.dataset.create(
            project_id=dst_project_id,
            name=name,
            parent_id=parent_id,
            change_name_if_conflict=False,
        )
        dst_datasets.append(created)
        logger.info(
            f"Created dataset '{name}' with parent_id {parent_id}",
            extra={"dataset_id": created.id},
        )
        return created

    src_parents = get_parents_chain(src_dataset_info, src_datasets)
    src_parents.reverse()

    current_parent_id = None
    dataset = None
    for src_parent in src_parents:
        dataset = ensure_dataset_exists(src_parent.name, current_parent_id)
        current_parent_id = dataset.id

    return dataset


def merge_datasets(
    dst_project_id: int,
    dataset_infos: List[sly.DatasetInfo],
    options: Dict,
    progress_cb=None,
):
    if len(dataset_infos) == 0:
        return 0
    datasets_by_src_project = {}
    for ds in dataset_infos:
        datasets_by_src_project.setdefault(ds.project_id, []).append(ds)
    dst_datasets = api.dataset.get_list(dst_project_id, recursive=True)
    cloned_n = 0
    for src_project_id, src_dataset_infos in datasets_by_src_project.items():
        src_project_info = api.project.get_info_by_id(src_project_id)
        assign_workflow(src_project_id, dst_project_id)

        if options.get(JSONKEYS.CLONE_ANNOTATIONS, False):
            project_meta = merge_project_meta(src_project_id, dst_project_id)
        else:
            project_meta = sly.ProjectMeta.from_json(
                api.project.get_meta(src_project_id)
            )

        src_datasets = api.dataset.get_list(src_project_id, recursive=True)
        for src_dataset_info in src_dataset_infos:
            dst_dataset_info = get_or_create_dataset_in_dst(
                src_dataset_info, src_datasets, dst_project_id, dst_datasets
            )
            cloned = clone_items(
                src_dataset_id=src_dataset_info.id,
                dst_dataset_id=dst_dataset_info.id,
                project_type=src_project_info.type,
                project_meta=project_meta,
                options=options,
                progress_cb=progress_cb,
            )
            cloned_n += len(cloned)
    return cloned_n


def merge_items(
    dst_project_id: int,
    items: List[Dict],
    src_project_info: sly.ProjectInfo,
    options: Dict,
    progress_cb=None,
):
    item_ids = [item[JSONKEYS.ID] for item in items]
    src_datasets = api.dataset.get_list(src_project_info.id, recursive=True)
    dst_datasets = api.dataset.get_list(dst_project_id, recursive=True)
    if options.get(JSONKEYS.CLONE_ANNOTATIONS, False):
        project_meta = merge_project_meta(src_project_info.id, dst_project_id)
    else:
        project_meta = sly.ProjectMeta.from_json(
            api.project.get_meta(src_project_info.id)
        )
    cloned_n = 0
    tasks = []
    for src_dataset in src_datasets:
        tasks.append(
            executor.submit(get_item_infos, src_dataset.id, None, src_project_info.type)
        )
    for task in as_completed(tasks):
        item_infos = task.result()
        if len(item_infos) == 0:
            continue
        this_dataset_item_infos = []
        for item_info in item_infos:
            if item_info.id not in item_ids:
                continue
            this_dataset_item_infos.append(item_info)
        if len(this_dataset_item_infos) == 0:
            continue
        src_dataset_info = next(
            (
                ds
                for ds in src_datasets
                if ds.id == this_dataset_item_infos[0].dataset_id
            ),
            None,
        )
        dst_dataset_info = get_or_create_dataset_in_dst(
            src_dataset_info,
            src_datasets=src_datasets,
            dst_project_id=dst_project_id,
            dst_datasets=dst_datasets,
        )
        cloned = clone_items(
            src_dataset_id=src_dataset_info.id,
            dst_dataset_id=dst_dataset_info.id,
            project_type=src_project_info.type,
            project_meta=project_meta,
            options=options,
            progress_cb=progress_cb,
            src_infos=this_dataset_item_infos,
        )
        cloned_n += len(cloned)
    return cloned_n


def merge(state: Dict):
    source = state[JSONKEYS.SOURCE]
    destination = state[JSONKEYS.DESTINATION]
    options = state[JSONKEYS.OPTIONS]
    items = state[JSONKEYS.ITEMS]

    src_team_id = source[JSONKEYS.TEAM][JSONKEYS.ID]
    src_workspace_id = source.get(JSONKEYS.WORKSPACE, {}).get(JSONKEYS.ID, None)
    src_project_id = source.get(JSONKEYS.PROJECT, {}).get(JSONKEYS.ID, None)
    src_dataset_id = source.get(JSONKEYS.DATASET, {}).get(JSONKEYS.ID, None)

    dst_team_id = destination[JSONKEYS.TEAM][JSONKEYS.ID]
    dst_workspace_id = destination.get(JSONKEYS.WORKSPACE, {}).get(JSONKEYS.ID, None)
    dst_project_id = destination.get(JSONKEYS.PROJECT, {}).get(JSONKEYS.ID, None)
    dst_dataset_id = destination.get(JSONKEYS.DATASET, {}).get(JSONKEYS.ID, None)

    if not dst_project_id:
        raise ValueError("Destination project ID is required for merge operation")

    project_items = [item for item in items if item[JSONKEYS.TYPE] == JSONKEYS.PROJECT]
    if len(project_items) > 0:
        raise ValueError(
            "Merging projects is not supported. Please select datasets or items to merge."
        )
    dataset_items = [item for item in items if item[JSONKEYS.TYPE] == JSONKEYS.DATASET]
    image_items = [item for item in items if item[JSONKEYS.TYPE] == JSONKEYS.IMAGE]

    items_to_create = len(image_items)
    if len(dataset_items) > 0:
        dataset_ids = [item[JSONKEYS.ID] for item in dataset_items]
        tasks = []
        for dataset_id in dataset_ids:
            tasks.append(executor.submit(api.dataset.get_info_by_id, dataset_id))
        dataset_infos: List[sly.DatasetInfo] = [
            task.result() for task in as_completed(tasks)
        ]
        items_to_create += sum(
            [ds.items_count for ds in dataset_infos if ds.items_count is not None]
        )

    progress = sly.Progress(message="Cloning items", total_cnt=items_to_create)

    def _progress_cb(n=1):
        if not n:
            return
        progress.iters_done_report(n)

    cloned_items_n = 0
    if dataset_items:
        cloned_items_n += merge_datasets(
            dst_project_id, dataset_infos, options, progress_cb=_progress_cb
        )
    if image_items:
        if src_project_id is None:
            raise ValueError("Source project ID is required to merge items")
        assign_workflow(src_project_id, dst_project_id)
        src_project_info = api.project.get_info_by_id(src_project_id)
        cloned_items_n += merge_items(
            dst_project_id, items, src_project_info, options, progress_cb=_progress_cb
        )
    logger.info(f"Total cloned items: {cloned_items_n}")


# ------------------------------------ Transfer Annotated Items ----------------------------------- #


def sync_call(coro):
    """
    This function is used to run asynchronous functions in synchronous context.

    :param coro: Asynchronous function.
    :type coro: Coroutine
    :return: Result of the asynchronous function.
    :rtype: Any
    """
    import asyncio

    loop = sly.utils.get_or_create_event_loop()

    if loop.is_running():
        future = asyncio.run_coroutine_threadsafe(coro, loop=loop)
        return future.result()
    else:
        return loop.run_until_complete(coro)


def _find_parent(id: int, dst_datasets: List[sly.DatasetInfo]):
    """Find parent dataset info by id in list of datasets"""
    for ds in dst_datasets:
        if ds.id == id:
            return ds
    return None


def get_parents_chain(
    ds: sly.DatasetInfo, dst_datasets: List[sly.DatasetInfo]
) -> List[sly.DatasetInfo]:
    """
    Get chain of parent datasets for defined dataset.
    Returns list of datasets from bottom to top including the dataset itself.
    If you dont need the dataset itself, you can use `get_parents_chain(ds.parent_id, dst_datasets)` or just pop the first element.
    """
    chain = []
    while ds is not None:
        chain.append(ds)
        ds = _find_parent(ds.parent_id, dst_datasets)
    return chain


def ensure_datasets_deletion(
    dst_datasets: List[sly.DatasetInfo], empty_datasets: List[sly.DatasetInfo]
) -> Dict[int, bool]:
    """
    Determines which datasets should be deleted.
    A dataset is deleted if it is empty and all its children are also could be deleted.

    :param dst_datasets: List of all datasets in the project.
    :param empty_datasets: List of empty datasets.
    :return: A dictionary {dataset_id: should_delete (True/False)}.
    """

    # Initialize deletion map with all datasets marked as True
    dataset_deletion_map = {ds.id: True for ds in dst_datasets}
    dst_ids = [ds.id for ds in dst_datasets]

    # Build parent-child relationships
    parent_map = {ds.id: ds.parent_id for ds in dst_datasets}
    child_map = {ds.id: [] for ds in dst_datasets}

    for ds in dst_datasets:
        if ds.parent_id in dst_ids:
            child_map[ds.parent_id].append(ds.id)

    # Function to calculate the depth of a dataset
    def get_depth(ds_id):
        depth = 0
        while parent_map.get(ds_id, None) is not None:
            ds_id = parent_map[ds_id]
            depth += 1
        return depth

    # Sort datasets by depth (deepest first)
    sorted_datasets = sorted(
        dst_datasets, key=lambda ds: get_depth(ds.id), reverse=True
    )

    # Process datasets from bottom to top
    for ds in sorted_datasets:
        if ds not in empty_datasets:
            dataset_deletion_map[ds.id] = False  # Keep non-empty datasets
        else:
            # Check if all children are marked for deletion
            children = child_map.get(ds.id, [])
            if any(not dataset_deletion_map[child] for child in children):
                dataset_deletion_map[ds.id] = False  # Keep if any child must stay

        # Use parent_map to update parent status
        parent_id = parent_map.get(ds.id)
        if parent_id is not None and parent_id in dataset_deletion_map:
            # Parent should only be deleted if all its children are marked for deletion
            if all(dataset_deletion_map[child] for child in child_map[parent_id]):
                dataset_deletion_map[parent_id] = True
            else:
                dataset_deletion_map[parent_id] = False

    for ds in dst_datasets:
        logger.info(
            f"Dataset ID: {ds.id}, Name: {ds.name}, Delete: {dataset_deletion_map[ds.id]}"
        )

    return dataset_deletion_map


def create_dst_backup_version(
    dst_project: Union[int, sly.ProjectInfo], src_project_id: int
):
    try:
        if isinstance(dst_project, int):
            dst_project = api.project.get_info_by_id(dst_project)
        if dst_project.type == str(sly.ProjectType.IMAGES):
            logger.info(
                f"Trying to create version for DST Project ID: {dst_project.id} with name '{dst_project.name}'"
            )
            version = api.project.version.create(
                project_info=dst_project,
                version_title=f"Data Commander",
                version_description=f"This backup was created automatically by Supervisely after transferring annotated items from project ID: {src_project_id}",
            )
            if version:
                logger.info(f"Latest Version: {version}")
        else:
            logger.info(
                f"Versioning is not supported for project type: {dst_project.type}"
            )
            version = None
    except Exception as e:
        logger.error(
            f"Failed to create version for project ID: {dst_project.id}. Error: {e}"
        )
        version = None
    return version


def assign_workflow(
    src_project_id: int, dst_project_id: int, dst_version_id: int = None
):
    """
    Assign MLOps Workflow to source and destination projects.
    """
    global created_workflows
    if (src_project_id, dst_project_id) in created_workflows:
        return
    src_report = api.app.workflow.add_input_project(src_project_id, task_id=TASK_ID)
    dst_report = api.app.workflow.add_output_project(
        dst_project_id, version_id=dst_version_id, task_id=TASK_ID
    )
    if src_report != {} and dst_report != {}:
        logger.info(
            f"MLOps Workflow saved for source and destination project ID: {src_project_id} → ID: {dst_project_id}"
        )
    created_workflows.add((src_project_id, dst_project_id))


def transfer_from_dataset(
    src_dataset: Union[int, sly.DatasetInfo],
    destination: Destination,
    options: Options,
    update_meta: bool = True,
    src_project: Optional[Union[int, sly.ProjectInfo]] = None,
    target_dataset: Optional[Union[int, sly.DatasetInfo]] = None,
    parent_project: Optional[Union[int, sly.ProjectInfo]] = None,
    parent_dataset: Optional[Union[int, sly.DatasetInfo]] = None,
    completed_jobs: Optional[List[Union[int, LabelingJobInfo]]] = None,
) -> Tuple[List[sly.ImageInfo], int]:
    """
    Transfer annotated items from source dataset to destination dataset or project.
    Iterate over all jobs in source dataset and collect accepted items in completed jobs.
    Additionally collect intersecting items from awaiting jobs to exclude them from transfer,
    because annotation process is not finished for this items.

    :param src_dataset: Source dataset.
    :param destination: Destination object with information about destination project or dataset
    :param options: Options for transfer.
    :param update_meta: Update meta information in destination project.
    :param src_project: Source project information to optimize processing.
    :param target_dataset: Destination dataset ID or dataset information.
                        If provided, destination dataset already exists and will be used as destination.
                        This parameter is used for recursive processing of datasets when transferring items from project.
    :param parent_project: Parent destination project ID or project information, in wich destination dataset will be created.
    :param parent_dataset: Parent destination dataset ID or dataset information in wich destination dataset will be created.
    :param completed_jobs: List of completed jobs for case of processing only specific jobs.

    return: List of created items
    """
    global merged_meta

    create_dataset = False

    # Case: src = dataset, dst = project
    if destination.level == JSONKEYS.PROJECT and not any(
        [parent_dataset, parent_project]
    ):
        create_dataset = True
        parent_project = destination.info
    # Case: src = dataset, dst = dataset
    elif destination.level == JSONKEYS.DATASET and not any(
        [parent_dataset, parent_project]
    ):
        create_dataset = True
        parent_dataset = destination.info.parent_id
        parent_project = destination.info.project_id

    # Case: src = project, dst = dataset
    elif target_dataset is not None:
        pass
    else:
        raise ValueError("Destination is not supproted")

    if isinstance(parent_project, int):
        parent_project = api.project.get_info_by_id(parent_project)

    if isinstance(target_dataset, int):
        target_dataset = api.dataset.get_info_by_id(target_dataset)

    if isinstance(src_dataset, int):
        src_dataset = api.dataset.get_info_by_id(src_dataset)

    logger.info(
        f"Start processing dataset ID: {src_dataset.id} with name '{src_dataset.name}'"
    )
    if src_project is None:
        logger.debug("Getting source ProjectInfo info by dataset ID")
        src_project = api.project.get_info_by_id(src_dataset.project_id)
    elif isinstance(src_project, int):
        src_project = api.project.get_info_by_id(src_project)

    jobs_list = api.labeling_job.get_list(
        team_id=src_project.team_id,
        project_id=src_project.id,
        dataset_id=src_dataset.id,
    )
    if len(jobs_list) == 0:
        logger.info(
            f"Dataset ID: {src_dataset.id} with name '{src_dataset.name}' has no jobs. Skipping"
        )
        return [], None
    if completed_jobs is None:
        completed_jobs = [
            job
            for job in jobs_list
            if job.status == JSONKEYS.COMPLETED and job.accepted_images_count != 0
        ]

    if len(completed_jobs) == 0:
        logger.info("No completed jobs with accepted items. Skipping dataset")
        return [], None

    if isinstance(completed_jobs[0], int):
        temp_infos = [
            api.labeling_job.get_info_by_id(job_id) for job_id in completed_jobs
        ]
        completed_jobs = temp_infos

    awaiting_jobs = [job for job in jobs_list if job.status != JSONKEYS.COMPLETED]
    completed_items = []
    intersecting_items = []
    for job in completed_jobs:
        logger.info(
            f"Collecting accepted items from job ID: {job.id} with name '{job.name}'"
        )
        job_info = api.labeling_job.get_info_by_id(job.id)
        items = [
            item
            for item in job_info.entities
            if item[JSONKEYS.REVIEW_STATUS] == JSONKEYS.ACCEPTED
        ]
        if len(items) != 0:
            completed_items.extend(items)

    completed_ids = list(set([item[JSONKEYS.ID] for item in completed_items]))
    for job in awaiting_jobs:
        logger.info(
            f"Collecting intersecting items from job ID: {job.id} with name '{job.name}'"
        )
        job_info = api.labeling_job.get_info_by_id(job.id)
        intersecting_items.extend(
            [item for item in job_info.entities if item[JSONKEYS.ID] in completed_ids]
        )
    intersecting_ids = list(set([item[JSONKEYS.ID] for item in intersecting_items]))
    move_ids = list(set(completed_ids) - set(intersecting_ids))

    if len(move_ids) == 0:
        logger.info("No items to transfer")
        return [], None

    if update_meta:
        logger.info("Merging destination project meta with meta from source project")
        if target_dataset:
            parent_project_id = target_dataset.project_id
        else:
            parent_project_id = parent_project.id
        merged_meta = merge_project_meta(src_project.id, parent_project_id)
        logger.info("Meta has been updated")

    # Case: Dataset transfer not using the `process_tli_project` method.
    if not target_dataset and create_dataset:
        if options.conflict_resolution_mode == JSONKEYS.CONFLICT_RENAME:
            original_description = (
                f"Original description: {src_project.description}"
                if src_project.description
                else ""
            )
            logger.info(
                "Conflict resolution mode is set to 'rename'. Create dataset with new name"
            )
            target_dataset = run_in_executor(
                api.dataset.create,
                parent_project.id,
                src_dataset.name,
                f"Dataset created from dataset ID: {src_dataset.id} with name '{src_dataset.name}'. {original_description}",
                change_name_if_conflict=True,
                parent_id=destination.dataset_id,
            )
            logger.info(
                f"Dataset created with ID: {target_dataset.id} and name '{target_dataset.name}'"
            )
            if src_dataset.custom_data:
                run_in_executor(
                    api.dataset.update,
                    target_dataset.id,
                    custom_data=src_dataset.custom_data,
                )
                logger.info(f"Dataset custom data has been updated")
        else:
            raise NotImplementedError(
                f"Conflict resolution mode '{options.conflict_resolution_mode}' is not implemented"
            )

    logger.info(
        f"Start transferring items for dataset ID: {src_dataset.id} with name '{src_dataset.name}'"
    )

    item_infos = get_item_infos(
        dataset_id=src_dataset.id, item_ids=move_ids, project_type=src_project.type
    )
    progress_clone = tqdm(desc="Transferring items", total=len(item_infos))
    created_items = clone_items(
        src_dataset_id=src_dataset.id,
        dst_dataset_id=target_dataset.id,
        project_type=src_project.type,
        project_meta=merged_meta,
        options=options.to_dict(),
        progress_cb=progress_clone,
        src_infos=item_infos,
    )
    logger.info(
        f"Finished transferring items for dataset ID: {src_dataset.id} with name '{src_dataset.name}'"
    )

    if options.transfer_mode == JSONKEYS.ACTION_MOVE:  # TODO hardcoded to copy for now
        logger.info(f"Start removing {len(move_ids)} items from source dataset")
        progress_move = tqdm(
            total=len(move_ids), desc="Removing items from source dataset"
        )
        api.image.remove_batch(move_ids, progress_cb=progress_move)

    logger.info(
        f"Finished processing dataset ID: {src_dataset.id} with name '{src_dataset.name}'"
    )
    return created_items, target_dataset.project_id


def transfer_from_project(
    src_project: Union[sly.ProjectInfo, int],
    destination: Destination,
    options: Options,
) -> sly.ProjectInfo:
    """
    Transfer annotated images from source project to destination project or dataset.

    :param src_project: Source project ID or ProjectInfo object.
    :param destination: Destination object with information about destination project or dataset.
    :param options: Options for transfer.

    return: Destination project info.
    """

    global merged_meta

    if isinstance(src_project, int):
        src_project = api.project.get_info_by_id(src_project)
    message = (
        f"Start processing project ID: {src_project.id} with name '{src_project.name}'"
    )
    logger.info(
        f"{message}, resulting in a single dataset"
        if not options.preserve_structure
        else f"{message} with keeping structure"
    )

    project_type = src_project.type
    original_description = (
        f"Original description: {src_project.description}"
        if src_project.description
        else ""
    )

    if options.conflict_resolution_mode != JSONKEYS.CONFLICT_RENAME:
        raise NotImplementedError(
            f"Conflict resolution mode '{options.conflict_resolution_mode}' is not implemented for Transferring Annotated Items"
        )

    if (
        destination.level == Level.WORKSPACE
        and options.conflict_resolution_mode == JSONKEYS.CONFLICT_RENAME
    ):
        logger.info(
            f"Destination is workspace. Creating project with name '{src_project.name}'"
        )
        dst_project = api.project.create(
            workspace_id=destination.workspace_id,
            name=src_project.name,
            description=f"Project created from project ID: {src_project.id} with name '{src_project.name}'. {original_description}",
            type=project_type,
            change_name_if_conflict=True,
        )
        api.project.update_settings(dst_project.id, src_project.settings)
        dst_dataset = None
        logger.info(
            f"Project created with ID: {dst_project.id} and name '{dst_project.name}'"
        )
    elif (
        destination.level == Level.PROJECT
        and options.conflict_resolution_mode == JSONKEYS.CONFLICT_RENAME
    ):
        logger.info(
            f"Destination is project. Creating dataset with name '{src_project.name}'"
        )
        dst_project = destination.info
        dst_dataset = run_in_executor(
            api.dataset.create,
            dst_project.id,
            src_project.name,
            f"Dataset created from project ID: {src_project.id} with name '{src_project.name}'. {original_description}",
            change_name_if_conflict=True,
            parent_id=None,
        )
        logger.info(
            f"Dataset created with ID: {dst_dataset.id} and name '{dst_dataset.name}'"
        )
    elif (
        destination.level == Level.DATASET
        and options.conflict_resolution_mode == JSONKEYS.CONFLICT_RENAME
    ):
        logger.info(
            f"Destination is dataset. Creating dataset with name '{src_project.name}'"
        )
        dst_project = api.project.get_info_by_id(destination.info.project_id)
        dst_dataset = run_in_executor(
            api.dataset.create,
            dst_project.id,
            src_project.name,
            f"Dataset created from project ID: {src_project.id} with name '{src_project.name}'. {original_description}",
            change_name_if_conflict=True,
            parent_id=destination.info.id,
        )
        logger.info(
            f"Dataset created with ID: {dst_dataset.id} and name '{dst_dataset.name}'"
        )

    merged_meta = run_in_executor(merge_project_meta, src_project.id, dst_project.id)

    created_datasets: List[CreatedDataset] = []
    src_datasets_tree = run_in_executor(api.dataset.get_tree, src_project.id)
    src_datasets: List[sly.DatasetInfo] = flatten_tree_sorted_name(src_datasets_tree)
    logger.info("Start creating empty destination datasets")
    progress_create_ds = sly.Progress(
        total_cnt=len(src_datasets), message="Creating datasets"
    )
    for ds, children in src_datasets_tree.items():
        created_datasets.extend(
            create_dataset_recursively(
                project_type=project_type,
                project_meta=merged_meta,
                dataset_info=ds,
                children=children,
                dst_project_id=dst_project.id,
                dst_dataset_id=dst_dataset.id if dst_dataset else None,
                options=options.to_dict(),
                should_clone_items=False,
                progress_cb=progress_create_ds,
            )
        )
    # Only works if conflict resolution != skip
    # in case of skip, len(created_datasets_infos) may be less than len(src_datasets)
    # For now this is not a problem, because the only conflict resolution mode supported is rename
    created_datasets_infos: List[sly.DatasetInfo] = [
        ds.dst_dataset for ds in created_datasets if ds is not None
    ]
    ids_map = {ds.id: ds for ds in created_datasets_infos}
    dst_datasets = tree_from_list(created_datasets_infos)
    dst_datasets: List[sly.DatasetInfo] = flatten_tree_by_map(dst_datasets, ids_map)

    progress_project = tqdm(total=len(src_datasets), desc="Processing datasets")
    empty_dst_datasets = []
    for src_ds, dst_ds in zip(src_datasets, dst_datasets):
        created_items, _ = transfer_from_dataset(
            src_dataset=src_ds,
            destination=destination,  # doesn't matter for this case
            src_project=src_project,
            options=options,
            update_meta=False,
            target_dataset=dst_ds,
        )
        if len(created_items) == 0:
            empty_dst_datasets.append(dst_ds)
        progress_project(1)

    dataset_deletion_map = ensure_datasets_deletion(
        dst_datasets=dst_datasets,
        empty_datasets=empty_dst_datasets,
    )
    for ds_id, to_delete in dict(
        sorted(
            dataset_deletion_map.items(), key=lambda item: int(item[0]), reverse=True
        )
    ).items():
        if to_delete:
            logger.info(
                f"Removing dataset ID: {ds_id} with name '{ids_map[ds_id].name}' "
            )
            try:
                run_in_executor(api.dataset.remove, ds_id)
            except Exception as e:
                logger.info(
                    f"⚠️ Failed to remove dataset ID: {ds_id} with name '{ids_map[ds_id].name}'. It seems that dataset already removed"
                )

    if destination.level in (Level.PROJECT, Level.DATASET) and all(
        to_delete is True for to_delete in dataset_deletion_map.values()
    ):
        logger.info(
            f"All destination datasets were deleted. Removing parent dataset ID: {dst_dataset.id} with name '{dst_dataset.name}'"
        )
        api.dataset.remove(dst_dataset.id)
        dst_project = None

    elif destination.level == Level.WORKSPACE and all(
        to_delete is True for to_delete in dataset_deletion_map.values()
    ):
        logger.info(
            f"All destination datasets were deleted. Removing project ID: {dst_project.id} with name '{dst_project.name}'"
        )
        api.project.remove(dst_project.id)
        dst_project = None

    logger.info(
        f"Finished processing project ID: {src_project.id} with name '{src_project.name}'"
    )

    return dst_project


def transfer_from_jobs(
    jobs: Union[int, LabelingJobInfo],
    destination: Destination,
    options: Options,
):
    """
    Transfer annotated items from selected labeling jobs to destination project or dataset.
    In this case we collect items only from selected and completed jobs excluding items from awaiting jobs.

    :param jobs: List of job IDs or LabelingJobInfo objects.
    :param destination: Destination object with information about destination project or dataset.
    :param options: Options for transfer.
    """
    dataset_jobs_map = defaultdict(list)
    src_dst_project_map = {}
    if isinstance(jobs[0], int):
        jobs = [api.labeling_job.get_info_by_id(job_id) for job_id in jobs]

    for job_info in jobs:
        if job_info.status != JSONKEYS.COMPLETED:
            logger.info(
                f"Job ID: {job_info.id} with name '{job_info.name}' is not completed. Skipping"
            )
            continue
        dataset_jobs_map[job_info.dataset_id].append(job_info)

    for dataset_id, job_list in dataset_jobs_map.items():
        src_dataset = api.dataset.get_info_by_id(dataset_id)
        transfered_items, dst_project_id = transfer_from_dataset(
            src_dataset=src_dataset,
            destination=destination,
            options=options,
            update_meta=True,
            completed_jobs=job_list,
        )

        if transfered_items and str(src_dataset.project_id) not in src_dst_project_map:
            dst_project = api.project.get_info_by_id(dst_project_id)
            src_dst_project_map[src_dataset.project_id] = dst_project

    for src_project_id, dst_project in src_dst_project_map.items():
        version = create_dst_backup_version(
            dst_project=dst_project, src_project_id=src_project_id
        )
        assign_workflow(
            src_project_id=src_project_id,
            dst_project_id=dst_project.id,
            dst_version_id=version,
        )


def transfer_from_queue(
    queue_id: int, destination: Destination, options: Options, source: Source
):
    """
    Transfer annotated items from selected labeling queue to destination project or dataset.
    It is similar to transferring items from jobs, but in this case we collect items from all jobs in the queue.

    :param queue_id: Queue ID.
    :param destination: Destination object with information about destination project or dataset.
    :param options: Options for transfer
    """
    jobs_list = api.labeling_job.get_list(team_id=source.team_id, queue_ids=[queue_id])
    transfer_from_jobs(jobs=jobs_list, destination=destination, options=options)


def transfer_labeled_items(state: Dict):
    """
    This function uses a state dictionary to extract information about the source, destination, options, and items to transfer.
    The state is extracted from environment variables, which are set by UI calls in the Data Organizer menu or Data Commander apps.
    """
    source: dict = state[JSONKEYS.SOURCE]
    destination: dict = state[JSONKEYS.DESTINATION]
    options: dict = state[JSONKEYS.OPTIONS]
    items: dict = state[JSONKEYS.ITEMS]

    destination = Destination.from_dict(destination)
    options = Options.from_dict(options)
    source[JSONKEYS.ITEMS] = items
    source = Source.from_dict(source)

    if len(source.items) == 0:
        raise ValueError("Items list is empty")

    project_items = [
        item for item in source.items if item[JSONKEYS.TYPE] == JSONKEYS.PROJECT
    ]
    dataset_items = [
        item for item in source.items if item[JSONKEYS.TYPE] == JSONKEYS.DATASET
    ]
    job_items = [item for item in source.items if item[JSONKEYS.TYPE] == JSONKEYS.JOB]
    queue_items = [
        item for item in source.items if item[JSONKEYS.TYPE] == JSONKEYS.QUEUE
    ]

    if len(project_items) > 0:
        for item in project_items:
            dst_project_info = transfer_from_project(
                item[JSONKEYS.ID], destination=destination, options=options
            )
            if dst_project_info:
                version = create_dst_backup_version(dst_project_info, item[JSONKEYS.ID])
                assign_workflow(item[JSONKEYS.ID], dst_project_info.id, version)

    if len(dataset_items) > 0:
        project_datasets_map = defaultdict(list)
        dataset_infos = [
            api.dataset.get_info_by_id(item[JSONKEYS.ID]) for item in dataset_items
        ]
        for ds in dataset_infos:
            project_datasets_map[ds.project_id].append(ds)
        for src_project_id, datasets in project_datasets_map.items():
            dst_project_info = None
            for dataset in datasets:
                dst_items, dst_project_id = transfer_from_dataset(
                    src_dataset=dataset, destination=destination, options=options
                )
                if dst_items != [] and dst_project_info is None:
                    dst_project_info = api.project.get_info_by_id(dst_project_id)

            if dst_project_info:
                version = create_dst_backup_version(dst_project_info, src_project_id)
                assign_workflow(src_project_id, dst_project_info.id, version)

    if len(job_items) > 0:
        jobs = [item[JSONKEYS.ID] for item in job_items]
        transfer_from_jobs(jobs=jobs, destination=destination, options=options)

    if len(queue_items) > 0:
        for item in queue_items:
            transfer_from_queue(
                queue_id=item[JSONKEYS.ID],
                destination=destination,
                options=options,
                source=source,
            )


def _maybe_save_ids_to_project_custom_data(state: Dict):
    options = state[JSONKEYS.OPTIONS]
    if options.get(JSONKEYS.SAVE_IDS_TO_PROJECT_CUSTOM_DATA, False):
        task_id = sly.env.task_id(raise_not_found=False)
        if task_id is not None:
            dst_project_id = state[JSONKEYS.DESTINATION][JSONKEYS.PROJECT][JSONKEYS.ID]
            api.project.add_import_history(id=dst_project_id, task_id=task_id)


# ----------------------------------------- Main Section ----------------------------------------- #


def main():
    state = extract_state_from_env()
    logger.info("State:", extra=state)
    action = state[JSONKEYS.ACTION]
    if action == "move":
        copy_or_move(state, move=True)
    elif action == "copy":
        copy_or_move(state)
    elif action == "transfer_labeled_items":
        transfer_labeled_items(state)
    elif action == "merge":
        merge(state)
    else:
        raise ValueError(f"Unsupported action: {action}")
    _maybe_save_ids_to_project_custom_data(state)


if __name__ == "__main__":
    sly.main_wrapper("Data Commander", main)
