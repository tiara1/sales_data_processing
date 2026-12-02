# Databricks notebook source
import os, sys, pytest

exit_code = pytest.main(
    [
        os.path.join(os.getcwd(), "tests"),
        "-v",
        "-p",
        "no:cacheprovider",
    ]
)
assert exit_code == 0, f"pytest failed with exit code {exit_code}"