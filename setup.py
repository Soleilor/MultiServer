from setuptools import find_packages, setup

setup(
    name="multiserver",
    version="0.1.0",
    description="SSH-based inventory and artifact transfer for research servers",
    python_requires=">=3.9",
    packages=find_packages(),
    package_data={"multiserver.dashboard": ["*.html", "*.css", "*.js"]},
    include_package_data=True,
    install_requires=["PyYAML>=6.0", "fastapi>=0.110", "uvicorn>=0.27"],
    extras_require={"test": ["httpx>=0.27"]},
    entry_points={"console_scripts": [
        "multiserver=multiserver.cli:main",
        "multiserver-api=multiserver.api:main",
        "multiserver-mcp=multiserver.mcp_server:main",
    ]},
)
