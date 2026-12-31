#!/bin/bash

set -e
set -x

ENV_FILE=/tmp/env.sh

. ${ENV_FILE}

# setup MODULE_SRC_DIR env var
cwd=`pwd`
if [ -z "${MODULE_SRC_DIR}" ]; then
    if [ -e "$cwd/src/amqp-module.cpp" ]; then
        MODULE_SRC_DIR=$cwd
    else
        MODULE_SRC_DIR=$WORKDIR/module-amqp
    fi
fi
echo "export MODULE_SRC_DIR=${MODULE_SRC_DIR}" >> ${ENV_FILE}

echo "export QORE_UID=999" >> ${ENV_FILE}
echo "export QORE_GID=999" >> ${ENV_FILE}

. ${ENV_FILE}

export MAKE_JOBS=4

# install SASL modules required for proton PLAIN authentication
# A failure here must stop the job: without the modules the broker connection fails with "no worthy mechs" and
# every test that connects fails one by one, hiding the cause.  (An "apt-get update && apt-get install" list skips the
# install without failing the job when only the update fails, as it does when the network is unreachable.)
if ! dpkg -s libsasl2-modules > /dev/null 2>&1; then
    apt-get update -qq
    apt-get install -y -qq libsasl2-modules
fi
dpkg -s libsasl2-modules > /dev/null

# build module and install
echo && echo "-- building module --"
mkdir -p ${MODULE_SRC_DIR}/build
cd ${MODULE_SRC_DIR}/build
cmake .. -DCMAKE_BUILD_TYPE=debug -DCMAKE_INSTALL_PREFIX=${INSTALL_PREFIX}
make -j${MAKE_JOBS}
make install

# build documentation
echo && echo "-- building docs --"
make -j${MAKE_JOBS} docs

# Verify that source-owned provider presentation catalogs match this checkout.
${MODULE_SRC_DIR}/test/docker_test/check-i18n.sh

# Verify Doxygen input validation (qore#9304)
python3 -I "${MODULE_SRC_DIR}/test/test_check_dox_inputs.py" -v

# create and start Artemis broker instance (Artemis pre-installed in deps image)
echo && echo "-- starting Artemis broker --"
${ARTEMIS_HOME}/bin/artemis create /tmp/amqp-broker \
    --user guest --password guest --allow-anonymous --silent
/tmp/amqp-broker/bin/artemis-service start
export AMQP_TEST_URL="amqp://guest:guest@localhost:5672"

broker_ready=
# wait for broker to be ready
for i in $(seq 1 30); do
    if /tmp/amqp-broker/bin/artemis check node --up 2>/dev/null; then
        echo "Broker is ready"
        broker_ready=1
        break
    fi
    sleep 1
done
# the tests need the broker: without it they fail one by one with connection errors that hide the cause
if [ -z "${broker_ready}" ]; then
    echo "ERROR: the AMQP broker did not become ready" >&2
    cat /tmp/amqp-broker/log/artemis.log 2>/dev/null | tail -50 >&2
    exit 1
fi

# add Qore user and group
groupadd -o -g ${QORE_GID} qore
useradd -o -m -d /home/qore -u ${QORE_UID} -g ${QORE_GID} qore

# own everything by the qore user
chown -R qore:qore ${MODULE_SRC_DIR}

# run the tests
export QORE_MODULE_DIR=${MODULE_SRC_DIR}/qlib:${MODULE_SRC_DIR}/build:${QORE_MODULE_DIR}
cd ${MODULE_SRC_DIR}
FAILED=0
# the tests must load the modules that this job built, not the copies that the image already has
${MODULE_SRC_DIR}/test/docker_test/check-loaded-modules.sh ${MODULE_SRC_DIR}/build gosu qore:qore

for test in test/*.qtest; do
    if ! gosu qore:qore env AMQP_TEST_URL="${AMQP_TEST_URL}" qore --enable-debug $test -vv; then
        FAILED=1
    fi
done

# ... and they still do once the tests have run
${MODULE_SRC_DIR}/test/docker_test/check-loaded-modules.sh ${MODULE_SRC_DIR}/build gosu qore:qore
exit $FAILED
