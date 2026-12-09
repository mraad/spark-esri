# build/ is cleared too: a stale build/lib would put deleted packages back into the wheel.
rm -rf build dist/*
pip wheel . --no-deps -w dist
