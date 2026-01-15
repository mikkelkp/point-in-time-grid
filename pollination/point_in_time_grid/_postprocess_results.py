"""Post-process DAG for point-in-time Grid-based."""
from pollination_dsl.dag import Inputs, GroupedDAG, task, Outputs
from dataclasses import dataclass
from pollination.path.copy import CopyFile
from pollination.honeybee_radiance_postprocess.grid import MergeFolderData
from pollination.honeybee_radiance_postprocess.spectral import PointInTimeResults

from pollination.alias.inputs.pit import point_in_time_metric_input


@dataclass
class PointInTimeGridPostProcess(GroupedDAG):
    """Post-process for point-in-time-grid."""

    # inputs
    results_folder = Inputs.folder(
        description='Daylight factor results input folder.'
    )

    grids_info = Inputs.file(
        description='Grids information from the original model.'
    )

    metric = Inputs.str(
        description='Text for the type of metric to be output from the calculation. '
        'Choose from: illuminance, irradiance, luminance, radiance.',
        default='illuminance', alias=point_in_time_metric_input,
        spec={'type': 'string',
              'enum': ['illuminance', 'irradiance', 'luminance', 'radiance']},
    )

    spectral_samples = Inputs.int(
        description='The number of spectral samples.', default=20,
        spec={'type': 'integer', 'minimum': 3, 'maximum': 24}
    )

    wavelength_minimum = Inputs.int(
        description='The minimum wavelength of the spectrum.', default=380
    )

    wavelength_maximum = Inputs.int(
        description='The maximum wavelength of the spectrum.', default=780
    )

    @task(template=MergeFolderData, annotations={'main_task': True})
    def restructure_results(self, input_folder=results_folder, extension='res'):
        return [
            {
                'from': MergeFolderData()._outputs.output_folder,
                'to': 'results/raw'
            }
        ]

    @task(template=CopyFile, needs=[restructure_results])
    def copy_grid_info(self, src=grids_info):
        return [
            {
                'from': CopyFile()._outputs.dst,
                'to': 'results/raw/grids_info.json'
            }
        ]

    @task(template=PointInTimeResults, needs=[restructure_results, copy_grid_info])
    def pit_single_channel(
        self, folder=restructure_results._outputs.output_folder,
        spectral_samples=spectral_samples, wavelength_minimum=wavelength_minimum,
        wavelength_maximum=wavelength_maximum,
        metric=metric
    ):
        return [
            {
                'from': PointInTimeResults()._outputs.metrics,
                'to': 'results'
            }
        ]

    results = Outputs.folder(
        source='results', description='Point-in-time-grid results.'
    )
