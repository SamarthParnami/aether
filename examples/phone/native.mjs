// Makes android/ and ios/ from React Native's own app template, which is a pinned devDependency. So the
// repo holds none of it: no Gradle wrapper, no keystore, no Xcode project.
import { cpSync, mkdirSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

const here = fileURLToPath(new URL('.', import.meta.url));
const template = `${here}node_modules/@react-native-community/template/template/`;
for (const dir of ['android', 'ios']) {
  rmSync(here + dir, { recursive: true, force: true });
  cpSync(template + dir, here + dir, { recursive: true });
}
renameSync(`${here}ios/_xcode.env`, `${here}ios/.xcode.env`);

// The test server speaks plain http. Android refuses that in a release build unless told otherwise.
mkdirSync(`${here}android/app/src/release`, { recursive: true });
writeFileSync(
  `${here}android/app/src/release/AndroidManifest.xml`,
  `<manifest xmlns:android="http://schemas.android.com/apk/res/android"
    xmlns:tools="http://schemas.android.com/tools">
  <application android:usesCleartextTraffic="true" tools:replace="android:usesCleartextTraffic" />
</manifest>
`,
);
