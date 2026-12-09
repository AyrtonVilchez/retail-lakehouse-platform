
import sys
import platform
from importlib.metadata import version

def main():

    print("=" * 50)
    print("RETAIL LAKEHOUSE PLATFORM")
    print("Environment validation")
    print("=" * 50)

    print(f"Python version: {sys.version}")
    print(f"Operating system: {platform.system()}")

    packages = [
        "faker",
        "pandas",
        "pytest",
        "python-dotenv"
    ]

    print("\nInstalled dependencies:")

    for package in packages:
        print(f"{package}: {version(package)}")

    print("\nEnvironment validation completed successfully.")

if __name__ == "__main__":
    main()
