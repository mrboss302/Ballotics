set -eu
export JAVA_HOME="/Applications/Android Studio.app/Contents/jbr/Contents/Home"
sdk="$HOME/Library/Android/sdk"
export PATH="$JAVA_HOME/bin:$sdk/build-tools/36.0.0:$sdk/platform-tools:$PATH"
api="$sdk/platforms/android-36.1/android.jar"
pkg=org.ballotics.lab01b
base="$PWD"
mkdir -p private/apk
cd private/apk
cat >AndroidManifest.xml <<EOF
<manifest xmlns:android="http://schemas.android.com/apk/res/android" package="$pkg"><uses-sdk android:minSdkVersion="30" android:targetSdkVersion="36"/><application android:debuggable="true"><activity android:name=".Bench" android:exported="true"/></application></manifest>
EOF
aapt2 link -I "$api" --manifest AndroidManifest.xml -o raw.apk
javac -source 11 -target 11 -cp "$api" -d . "$base/Bench.java"
d8 --min-api 30 --lib "$api" org/ballotics/lab01b/*.class
zip -q raw.apk classes.dex
zipalign -f 4 raw.apk ready.apk
if [ ! -f test.jks ];then keytool -genkeypair -alias test -keystore test.jks -storepass android -keypass android -dname CN=Local -keyalg RSA -validity 1;fi
apksigner sign --ks test.jks --ks-pass pass:android ready.apk
adb -s emulator-5580 install -r ready.apk
device(){ adb -s emulator-5580 "$@"; }
cd "$base/out"
device shell "run-as $pkg mkdir -p files"
COPYFILE_DISABLE=1 tar -cf - A.json B C/recent.json C/detail/119-2-S-329.json C/history/K000401 D.sqlite | device shell -T "run-as $pkg tar xf - -C files"
for mode in A B C D; do
 device shell "run-as $pkg rm -f files/$mode.csv"
 device shell am start -S -W -n "$pkg/.Bench" --es version "$mode"
 for i in {1..80};do
  device exec-out run-as "$pkg" cat "files/$mode.csv" >"$base/private/android-$mode.csv"
  if [ "$(wc -l <"$base/private/android-$mode.csv")" -ge 7 ];then break;fi
  sleep 1
 done
 test "$(wc -l <"$base/private/android-$mode.csv")" -eq 7
done
