# The application starts a storage server as soon as it boots, but the tests
# want to start (and stop) their own, so stop it first.
Application.stop(:kvstore)

ExUnit.start()
