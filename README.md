# LaunchDarkly Server-Side SDK for Salesforce Apex

[![Run CI](https://github.com/launchdarkly/apex-server-sdk/actions/workflows/ci.yml/badge.svg)](https://github.com/launchdarkly/apex-server-sdk/actions/workflows/ci.yml)

## Getting started

Download a release archive from the [GitHub Releases](https://github.com/launchdarkly/apex-server-sdk/releases) for use in your project. Refer to the [SDK documentation](https://launchdarkly.com/docs/sdk/server-side/apex?utm_source=github&utm_medium=sample_repo&utm_campaign=devrel&utm_term=growth&utm_content=apex_server_sdk_bridge_sse#getting-started) for complete instructions on getting started with using the SDK.

## Case sensitivity

Keys that differ only by letter case are not supported, for flags, for segments, or for
scope keys. Match the case of every key exactly as it appears in LaunchDarkly. Refer to "Key case
sensitivity" in the [API documentation](doc.md) for what the SDK does and does not guarantee.

## Learn more

Read our [documentation](https://launchdarkly.com/docs/home?utm_source=github&utm_medium=sample_repo&utm_campaign=devrel&utm_term=growth&utm_content=apex_server_sdk_bridge_sse) for in-depth instructions on configuring and using LaunchDarkly. You can also head straight to the [complete reference guide for this SDK](https://launchdarkly.com/docs/sdk/server-side/apex?utm_source=github&utm_medium=sample_repo&utm_campaign=devrel&utm_term=growth&utm_content=apex_server_sdk_bridge_sse).

## Testing

We run integration tests for all our SDKs using a centralized test harness. This approach gives us the ability to test for consistency across SDKs, as well as test networking behavior in a long-running application. These tests cover each method in the SDK, and verify that event sending, flag evaluation, stream reconnection, and other aspects of the SDK all behave correctly.

## Contributing

We encourage pull requests and other contributions from the community. Check out our [contributing guidelines](CONTRIBUTING.md) for instructions on how to contribute to this SDK.

## About LaunchDarkly

* LaunchDarkly is a continuous delivery platform that provides feature flags as a service and allows developers to iterate quickly and safely. We allow you to easily flag your features and manage them from the LaunchDarkly dashboard.  With LaunchDarkly, you can:
    * Roll out a new feature to a subset of your users (like a group of users who opt-in to a beta tester group), gathering feedback and bug reports from real-world use cases.
    * Gradually roll out a feature to an increasing percentage of users, and track the effect that the feature has on key metrics (for instance, how likely is a user to complete a purchase if they have feature A versus feature B?).
    * Turn off a feature that you realize is causing performance problems in production, without needing to re-deploy, or even restart the application with a changed configuration file.
    * Grant access to certain features based on user attributes, like payment plan (eg: users on the ‘gold’ plan get access to more features than users in the ‘silver’ plan). Disable parts of your application to facilitate maintenance, without taking everything offline.
* LaunchDarkly provides feature flag SDKs for a wide variety of languages and technologies. Read [our documentation](https://launchdarkly.com/docs/sdk?utm_source=github&utm_medium=sample_repo&utm_campaign=devrel&utm_term=growth&utm_content=apex_server_sdk_bridge_sse) for a complete list.
* Explore LaunchDarkly
    * [launchdarkly.com](https://launchdarkly.com/?utm_source=github&utm_medium=sample_repo&utm_campaign=devrel&utm_term=growth&utm_content=apex_server_sdk_bridge_sse "LaunchDarkly Main Website") for more information
    * [docs.launchdarkly.com](https://launchdarkly.com/docs/home?utm_source=github&utm_medium=sample_repo&utm_campaign=devrel&utm_term=growth&utm_content=apex_server_sdk_bridge_sse  "LaunchDarkly Documentation") for our documentation and SDK reference guides
    * [apidocs.launchdarkly.com](https://apidocs.launchdarkly.com/  "LaunchDarkly API Documentation") for our API documentation
    * [blog.launchdarkly.com](https://launchdarkly.com/blog?utm_source=github&utm_medium=sample_repo&utm_campaign=devrel&utm_term=growth&utm_content=apex_server_sdk_bridge_sse  "LaunchDarkly Blog Documentation") for the latest product updates
