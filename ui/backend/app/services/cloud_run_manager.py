from google.cloud import run_v2
from google.api_core.exceptions import GoogleAPIError


def stop_cloud_run_service(
    project_id: str,
    region: str,
    service_name: str,
) -> dict:
    """
    Stops a Cloud Run service by setting scaling to zero.
    """

    try:
        client = run_v2.ServicesClient()

        service_path = f"projects/{project_id}/locations/{region}/services/{service_name}"

        service = client.get_service(name=service_path)

        # Set min instance count to 0 (effectively stops it)
        service.template.scaling.min_instance_count = 0

        operation = client.update_service(service=service)
        operation.result()  # wait for completion

        return {
            "service_name": service_name,
            "status": "STOPPED",
        }

    except GoogleAPIError as exc:
        raise Exception(f"Failed to stop Cloud Run service: {exc}") from exc
