import setuptools


setuptools.setup(
    name="ext-fr-streaming-dataflow",
    version="0.1.0",
    packages=setuptools.find_packages(
        include=[
            "transforms",
            "transforms.*",
            "utils",
            "utils.*",
            "dq_handlers",
            "dq_handlers.*",
            "streaming",
            "streaming.*",
        ]
    ),
)
