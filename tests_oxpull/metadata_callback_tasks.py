"""
A callback whose module-level name carries metadata, for
tests_oxpull/test_metadata_callbacks.py. Module-level, as django.tasks requires.
"""

from django.tasks import task


@task
def traced_callback(label):
    return label


# The using() copy is bound to the name the dotted path imports, so a batch or
# workflow that stores the path enqueues the task with its metadata. Django
# 6.0's @task takes no metadata keyword, and this works there too.
traced_callback = traced_callback.using(metadata={"trace_id": "abc123"})
