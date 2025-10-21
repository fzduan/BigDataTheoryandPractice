package com.bigdata.hdfs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.IOUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.net.URI;

/**
 * HDFS 文件管理器
 * 提供基本的 HDFS 文件操作功能
 */
public class HDFSFileManager {
    private static final Logger logger = LoggerFactory.getLogger(HDFSFileManager.class);

    private FileSystem fileSystem;
    private Configuration configuration;

    /**
     * 构造函数，初始化 HDFS 连接
     * @param hdfsUri HDFS 的 URI，例如 "hdfs://localhost:9000"
     */
    public HDFSFileManager(String hdfsUri) throws IOException {
        configuration = new Configuration();
        configuration.set("fs.defaultFS", hdfsUri);
        fileSystem = FileSystem.get(URI.create(hdfsUri), configuration);
        logger.info("成功连接到 HDFS: {}", hdfsUri);
    }

    /**
     * 上传本地文件到 HDFS
     * @param localPath 本地文件路径
     * @param hdfsPath HDFS 目标路径
     * @param overwrite 是否覆盖已存在的文件
     * @return 上传是否成功
     */
    public boolean uploadFile(String localPath, String hdfsPath, boolean overwrite) {
        try {
            Path localFilePath = new Path(localPath);
            Path hdfsFilePath = new Path(hdfsPath);
            
            // 检查本地文件是否存在
            File localFile = new File(localPath);
            if (!localFile.exists()) {
                logger.error("本地文件不存在: {}", localPath);
                return false;
            }
            
            // 创建 HDFS 目标目录（如果不存在）
            Path hdfsParentDir = hdfsFilePath.getParent();
            if (!fileSystem.exists(hdfsParentDir)) {
                fileSystem.mkdirs(hdfsParentDir);
                logger.info("创建 HDFS 目录: {}", hdfsParentDir);
            }
            
            // 检查目标文件是否已存在
            if (fileSystem.exists(hdfsFilePath) && !overwrite) {
                logger.error("HDFS 文件已存在且不允许覆盖: {}", hdfsPath);
                return false;
            }
            
            // 执行文件上传
            fileSystem.copyFromLocalFile(false, overwrite, localFilePath, hdfsFilePath);
            logger.info("成功上传文件: {} -> {}", localPath, hdfsPath);
            return true;
            
        } catch (Exception e) {
            logger.error("文件上传失败: {}", e.getMessage());
            return false;
        }
    }

    /**
     * 从 HDFS 下载文件到本地
     * @param hdfsPath HDFS 文件路径
     * @param localPath 本地目标路径
     * @param overwrite 是否覆盖已存在的文件
     * @return 下载是否成功
     */
    public boolean downloadFile(String hdfsPath, String localPath, boolean overwrite) {
        try {
            Path hdfsFilePath = new Path(hdfsPath);
            Path localFilePath = new Path(localPath);
            
            // 检查 HDFS 文件是否存在
            if (!fileSystem.exists(hdfsFilePath)) {
                logger.error("HDFS 文件不存在: {}", hdfsPath);
                return false;
            }
            
            // 检查本地文件是否已存在
            File localFile = new File(localPath);
            if (localFile.exists() && !overwrite) {
                logger.error("本地文件已存在且不允许覆盖: {}", localPath);
                return false;
            }
            
            // 执行文件下载
            fileSystem.copyToLocalFile(false, hdfsFilePath, localFilePath, true);
            logger.info("成功下载文件: {} -> {}", hdfsPath, localPath);
            return true;
            
        } catch (Exception e) {
            logger.error("文件下载失败: {}", e.getMessage());
            return false;
        }
    }

    /**
     * 删除 HDFS 中的文件或目录
     * @param hdfsPath HDFS 路径
     * @param recursive 是否递归删除（用于目录）
     * @return 删除是否成功
     */
    public boolean deleteFile(String hdfsPath, boolean recursive) {
        try {
            Path path = new Path(hdfsPath);
            
            // 检查路径是否存在
            if (!fileSystem.exists(path)) {
                logger.error("HDFS 路径不存在: {}", hdfsPath);
                return false;
            }
            
            // 执行删除
            boolean result = fileSystem.delete(path, recursive);
            if (result) {
                logger.info("成功删除: {} (递归: {})", hdfsPath, recursive);
            } else {
                logger.error("删除失败: {}", hdfsPath);
            }
            return result;
            
        } catch (Exception e) {
            logger.error("删除操作失败: {}", e.getMessage());
            return false;
        }
    }

    /**
     * 递归列出目录中的所有文件和子目录
     * @param hdfsPath HDFS 目录路径
     * @param depth 当前递归深度（用于格式化输出）
     */
    public void listDirectory(String hdfsPath, int depth) {
        try {
            Path path = new Path(hdfsPath);
            
            // 检查路径是否存在
            if (!fileSystem.exists(path)) {
                logger.error("HDFS 路径不存在: {}", hdfsPath);
                return;
            }
            
            // 检查是否为目录
            if (!fileSystem.getFileStatus(path).isDirectory()) {
                logger.error("路径不是目录: {}", hdfsPath);
                return;
            }
            
            // 获取目录内容
            FileStatus[] fileStatuses = fileSystem.listStatus(path);
            
            for (FileStatus status : fileStatuses) {
                // 格式化输出
                StringBuilder indent = new StringBuilder();
                for (int i = 0; i < depth; i++) {
                    indent.append("  ");
                }
                
                if (status.isDirectory()) {
                    System.out.println(indent + "[DIR]  " + status.getPath().getName());
                    // 递归处理子目录
                    listDirectory(status.getPath().toString(), depth + 1);
                } else {
                    System.out.println(indent + "[FILE] " + status.getPath().getName() + 
                                     " (" + status.getLen() + " bytes)");
                }
            }
            
        } catch (Exception e) {
            logger.error("目录遍历失败: {}", e.getMessage());
        }
    }

    /**
     * 统计目录信息
     * @param hdfsPath HDFS 目录路径
     * @return DirectoryStats 对象，包含统计信息
     */
    public DirectoryStats getDirectoryStats(String hdfsPath) {
        try {
            Path path = new Path(hdfsPath);
            
            if (!fileSystem.exists(path) || !fileSystem.getFileStatus(path).isDirectory()) {
                logger.error("目录不存在: {}", hdfsPath);
                return null;
            }
            
            DirectoryStats stats = new DirectoryStats();
            collectStats(path, stats);
            return stats;
            
        } catch (Exception e) {
            logger.error("目录统计失败: {}", e.getMessage());
            return null;
        }
    }
    
    /**
     * 递归收集目录统计信息
     */
    private void collectStats(Path path, DirectoryStats stats) throws IOException {
        FileStatus[] fileStatuses = fileSystem.listStatus(path);
        
        for (FileStatus status : fileStatuses) {
            if (status.isDirectory()) {
                stats.directoryCount++;
                collectStats(status.getPath(), stats);
            } else {
                stats.fileCount++;
                stats.totalSize += status.getLen();
            }
        }
    }

    /**
     * 关闭 HDFS 连接
     */
    public void close() {
        try {
            if (fileSystem != null) {
                fileSystem.close();
                logger.info("HDFS 连接已关闭");
            }
        } catch (Exception e) {
            logger.error("关闭连接时出错: {}", e.getMessage());
        }
    }

    /**
     * 目录统计信息类
     */
    public static class DirectoryStats {
        private long fileCount;
        private long directoryCount;
        private long totalSize;
        
        public DirectoryStats() {
            this.fileCount = 0;
            this.directoryCount = 0;
            this.totalSize = 0;
        }
        
        // Getter 方法
        public long getFileCount() { return fileCount; }
        public long getDirectoryCount() { return directoryCount; }
        public long getTotalSize() { return totalSize; }
        
        @Override
        public String toString() {
            return String.format("目录统计: 文件数=%d, 目录数=%d, 总大小=%,d bytes (%.2f MB)", 
                               fileCount, directoryCount, totalSize, totalSize / (1024.0 * 1024.0));
        }
    }

    /**
     * 主方法，用于测试 HDFS 文件管理器
     */
    public static void main(String[] args) {
   	 HDFSFileManager manager = null;
	    try {
	        // 1. 创建 HDFSFileManager 实例
	        System.out.println("=== 1. 连接管理测试 ===");
	        manager = new HDFSFileManager("hdfs://localhost:9000");
	        System.out.println("HDFS连接建立成功");
	        
	        // 使用现有目录和文件
	        String projectDir = "/user/student/project";
	        String existingFile = projectDir + "/input/test.txt";
	        String tempDir = projectDir + "/temp";
	        
	        // 2. 目录遍历测试
	        System.out.println("\n=== 2. 目录遍历测试 ===");
	        System.out.println("项目目录完整结构:");
	        manager.listDirectory(projectDir, 0);
	        
	        // 3. 目录统计测试
	        System.out.println("\n=== 3. 目录统计测试 ===");
	        DirectoryStats projectStats = manager.getDirectoryStats(projectDir);
	        if (projectStats != null) {
	            System.out.println("项目目录统计:");
	            System.out.println(projectStats);
	        }
	        
	        DirectoryStats inputStats = manager.getDirectoryStats(projectDir + "/input");
	        if (inputStats != null) {
	            System.out.println("input目录统计:");
	            System.out.println(inputStats);
	        }
	        
	        // 4. 文件下载测试
	        System.out.println("\n=== 4. 文件下载测试 ===");
	        boolean downloadResult = manager.downloadFile(existingFile, "existing_file_downloaded.txt", true);
	        System.out.println("文件下载结果: " + (downloadResult ? "成功" : "失败"));
	        
	        // 显示下载文件的部分内容
	        if (downloadResult) {
	            System.out.println("下载文件的前5行内容:");
	            try {
	                java.nio.file.Files.lines(java.nio.file.Paths.get("existing_file_downloaded.txt"))
	                    .limit(5)
	                    .forEach(line -> System.out.println("  " + line));
	            } catch (Exception e) {
	                System.out.println("读取文件失败: " + e.getMessage());
	            }
	        }
	        
	        // 5. 文件上传测试（上传下载的文件副本到temp目录）
	        System.out.println("\n=== 5. 文件上传测试 ===");
	        boolean uploadResult = manager.uploadFile("existing_file_downloaded.txt", 
	            tempDir + "/uploaded_copy.txt", true);
	        System.out.println("文件上传结果: " + (uploadResult ? "成功" : "失败"));
	        
	        // 6. 验证上传后的目录结构
	        System.out.println("\n=== 6. 上传后目录结构验证 ===");
	        System.out.println("temp目录内容:");
	        manager.listDirectory(tempDir, 0);
	        
	        // 7. 文件删除测试（删除刚刚上传的文件）
	        System.out.println("\n=== 7. 文件删除测试 ===");
	        boolean deleteResult = manager.deleteFile(projectDir + "/input/file5.txt", false);
	        System.out.println("文件删除结果: " + (deleteResult ? "成功" : "失败"));
	        
	        // 8. 验证删除后的目录结构
	        System.out.println("\n=== 8. 删除后目录结构验证 ===");
	        System.out.println("删除后input目录内容:");
	        manager.listDirectory(projectDir+"/input", 0);
	        
	        // 9. 最终统计
	        System.out.println("\n=== 9. 最终目录统计 ===");
	        DirectoryStats finalStats = manager.getDirectoryStats(projectDir);
	        if (finalStats != null) {
	            System.out.println("最终项目目录统计:");
	            System.out.println(finalStats);
	        }
	        
	        System.out.println("\n=== 所有测试完成 ===");
	        
	    } catch (Exception e) {
	        System.err.println("测试过程中出错: " + e.getMessage());
	        e.printStackTrace();
	    } finally {
	        if (manager != null) {
	            manager.close();
	            System.out.println("HDFS连接已关闭");
	        }
	    }
	}
}
