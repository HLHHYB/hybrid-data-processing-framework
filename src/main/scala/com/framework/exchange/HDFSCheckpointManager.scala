package com.framework.exchange

import com.typesafe.scalalogging.LazyLogging
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path, FSDataOutputStream, FSDataInputStream}
import scala.util.{Try, Success, Failure}
import scala.io.Source
import java.io.{IOException, ByteArrayOutputStream}
import java.net.URI
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

/**
 * HDFS检查点管理器
 * 负责在HDFS上保存和读取中间处理结果
 * 
 * 功能：
 * - 保存Spark/Flink中间结果到HDFS
 * - 读取检查点数据进行恢复
 * - 检查点版本管理
 * - 元数据管理
 * 
 * @param hdfsUri HDFS URI (例如: "hdfs://localhost:9000")
 * @param checkpointRoot 检查点根目录，默认为"/framework/checkpoints"
 */
class HDFSCheckpointManager(hdfsUri: String, checkpointRoot: String = "/framework/checkpoints") extends LazyLogging {
  
  private val conf: Configuration = createHadoopConfiguration()
  private val fs: FileSystem = FileSystem.get(new URI(hdfsUri), conf)
  
  // 确保根目录存在
  initializeCheckpointDirectory()
  
  /**
   * 保存检查点数据到HDFS
   * 
   * @param path 相对路径（相对于checkpointRoot）
   * @param data 要保存的数据
   * @param version 可选版本号，用于版本控制
   * @return 保存成功返回true
   */
  def saveCheckpoint(path: String, data: String, version: Option[String] = None): Boolean = {
    val fullPath = buildCheckpointPath(path, version)
    
    try {
      // logger.info(s"保存检查点数据到: $fullPath")
      
      // 创建父目录
      val parentDir = fullPath.getParent
      if (!fs.exists(parentDir)) {
        fs.mkdirs(parentDir)
      // logger.debug(s"创建目录: $parentDir")
      }
      
      // 写入数据
      val outputStream: FSDataOutputStream = fs.create(fullPath, true) // true表示覆盖
      try {
        outputStream.writeUTF(data)
        outputStream.flush()
      // logger.info(s"✓ 检查点数据保存成功: $fullPath (大小: ${data.length} 字符)")
        
        // 保存元数据
        saveMetadata(path, version, data.length)
        true
        
      } finally {
        outputStream.close()
      }
      
    } catch {
      case ex: IOException =>
      // logger.error(s"保存检查点失败: $fullPath - ${ex.getMessage}", ex)
        false
      case ex: Exception =>
      // logger.error(s"保存检查点时发生意外错误: $fullPath - ${ex.getMessage}", ex)
        false
    }
  }
  
  /**
   * 从HDFS加载检查点数据
   * 
   * @param path 相对路径
   * @param version 可选版本号
   * @return 成功返回数据内容，失败返回None
   */
  def loadCheckpoint(path: String, version: Option[String] = None): Option[String] = {
    val fullPath = buildCheckpointPath(path, version)
    
    try {
      if (!fs.exists(fullPath)) {
      // logger.warn(s"检查点文件不存在: $fullPath")
        return None
      }
      
      // logger.info(s"加载检查点数据: $fullPath")
      
      val inputStream: FSDataInputStream = fs.open(fullPath)
      try {
        val data = inputStream.readUTF()
      // logger.info(s"✓ 检查点数据加载成功: $fullPath (大小: ${data.length} 字符)")
        Some(data)
        
      } finally {
        inputStream.close()
      }
      
    } catch {
      case ex: IOException =>
      // logger.error(s"加载检查点失败: $fullPath - ${ex.getMessage}", ex)
        None
      case ex: Exception =>
      // logger.error(s"加载检查点时发生意外错误: $fullPath - ${ex.getMessage}", ex)
        None
    }
  }
  
  /**
   * 保存二进制检查点数据
   * 适用于序列化的对象或压缩数据
   */
  def saveCheckpointBytes(path: String, data: Array[Byte], version: Option[String] = None): Boolean = {
    val fullPath = buildCheckpointPath(path, version)
    
    try {
      // logger.info(s"保存二进制检查点数据到: $fullPath")
      
      // 创建父目录
      val parentDir = fullPath.getParent
      if (!fs.exists(parentDir)) {
        fs.mkdirs(parentDir)
      }
      
      val outputStream: FSDataOutputStream = fs.create(fullPath, true)
      try {
        outputStream.write(data)
        outputStream.flush()
      // logger.info(s"✓ 二进制检查点数据保存成功: $fullPath (大小: ${data.length} 字节)")
        
        saveMetadata(path, version, data.length)
        true
        
      } finally {
        outputStream.close()
      }
      
    } catch {
      case ex: Exception =>
      // logger.error(s"保存二进制检查点失败: $fullPath - ${ex.getMessage}", ex)
        false
    }
  }
  
  /**
   * 加载二进制检查点数据
   */
  def loadCheckpointBytes(path: String, version: Option[String] = None): Option[Array[Byte]] = {
    val fullPath = buildCheckpointPath(path, version)
    
    try {
      if (!fs.exists(fullPath)) {
      // logger.warn(s"检查点文件不存在: $fullPath")
        return None
      }
      
      // logger.info(s"加载二进制检查点数据: $fullPath")
      
      val inputStream: FSDataInputStream = fs.open(fullPath)
      val outputStream = new ByteArrayOutputStream()
      
      try {
        val buffer = new Array[Byte](8192)
        var bytesRead = inputStream.read(buffer)
        
        while (bytesRead != -1) {
          outputStream.write(buffer, 0, bytesRead)
          bytesRead = inputStream.read(buffer)
        }
        
        val data = outputStream.toByteArray
      // logger.info(s"✓ 二进制检查点数据加载成功: $fullPath (大小: ${data.length} 字节)")
        Some(data)
        
      } finally {
        inputStream.close()
        outputStream.close()
      }
      
    } catch {
      case ex: Exception =>
      // logger.error(s"加载二进制检查点失败: $fullPath - ${ex.getMessage}", ex)
        None
    }
  }
  
  /**
   * 检查检查点是否存在
   */
  def checkpointExists(path: String, version: Option[String] = None): Boolean = {
    val fullPath = buildCheckpointPath(path, version)
    
    try {
      val exists = fs.exists(fullPath)
      // logger.debug(s"检查点存在性检查: $fullPath -> $exists")
      exists
    } catch {
      case ex: Exception =>
      // logger.error(s"检查检查点存在性失败: $fullPath - ${ex.getMessage}", ex)
        false
    }
  }
  
  /**
   * 删除检查点
   */
  def deleteCheckpoint(path: String, version: Option[String] = None): Boolean = {
    val fullPath = buildCheckpointPath(path, version)
    
    try {
      if (fs.exists(fullPath)) {
        val deleted = fs.delete(fullPath, false) // false表示非递归删除
        if (deleted) {
      // logger.info(s"✓ 检查点删除成功: $fullPath")
          // 同时删除元数据
          deleteMetadata(path, version)
        } else {
      // logger.warn(s"检查点删除失败: $fullPath")
        }
        deleted
      } else {
      // logger.warn(s"检查点不存在，无需删除: $fullPath")
        true
      }
    } catch {
      case ex: Exception =>
      // logger.error(s"删除检查点失败: $fullPath - ${ex.getMessage}", ex)
        false
    }
  }
  
  /**
   * 列出指定路径下的所有检查点
   */
  def listCheckpoints(path: String): List[String] = {
    val fullPath = new Path(checkpointRoot, path)
    
    try {
      if (!fs.exists(fullPath)) {
      // logger.debug(s"检查点路径不存在: $fullPath")
        return List.empty
      }
      
      val status = fs.listStatus(fullPath)
      val checkpoints = status
        .filter(_.isFile)
        .map(_.getPath.getName)
        .toList
        .sorted
      
      // logger.info(s"路径 $path 下找到 ${checkpoints.size} 个检查点: ${checkpoints.mkString(", ")}")
      checkpoints
      
    } catch {
      case ex: Exception =>
      // logger.error(s"列出检查点失败: $path - ${ex.getMessage}", ex)
        List.empty
    }
  }
  
  /**
   * 获取检查点信息
   */
  def getCheckpointInfo(path: String, version: Option[String] = None): Option[CheckpointInfo] = {
    val fullPath = buildCheckpointPath(path, version)
    
    try {
      if (!fs.exists(fullPath)) {
        return None
      }
      
      val status = fs.getFileStatus(fullPath)
      val info = CheckpointInfo(
        path = path,
        version = version,
        size = status.getLen,
        modificationTime = status.getModificationTime,
        owner = status.getOwner,
        group = status.getGroup
      )
      
      // logger.debug(s"检查点信息: $info")
      Some(info)
      
    } catch {
      case ex: Exception =>
      // logger.error(s"获取检查点信息失败: $fullPath - ${ex.getMessage}", ex)
        None
    }
  }
  
  /**
   * 清理旧的检查点
   * 
   * @param path 检查点路径
   * @param keepVersions 保留的版本数量
   */
  def cleanupOldCheckpoints(path: String, keepVersions: Int = 5): Int = {
    try {
      val checkpoints = listCheckpoints(path)
      if (checkpoints.length <= keepVersions) {
      // logger.info(s"检查点数量 ${checkpoints.length} <= 保留数量 $keepVersions，无需清理")
        return 0
      }
      
      val toDelete = checkpoints.dropRight(keepVersions)
      var deletedCount = 0
      
      // logger.info(s"清理旧检查点，保留最新 $keepVersions 个，删除 ${toDelete.size} 个")
      
      toDelete.foreach { checkpoint =>
        if (deleteCheckpoint(s"$path/$checkpoint")) {
          deletedCount += 1
        }
      }
      
      // logger.info(s"✓ 清理完成，删除了 $deletedCount 个检查点")
      deletedCount
      
    } catch {
      case ex: Exception =>
      // logger.error(s"清理检查点失败: $path - ${ex.getMessage}", ex)
        0
    }
  }
  
  /**
   * 关闭资源
   */
  def close(): Unit = {
    try {
      fs.close()
      // logger.info("HDFSCheckpointManager已关闭")
    } catch {
      case ex: Exception =>
      // logger.warn(s"关闭HDFSCheckpointManager失败: ${ex.getMessage}")
    }
  }
  
  // ==================== 私有方法 ====================
  
  private def createHadoopConfiguration(): Configuration = {
    val conf = new Configuration()
    
    // 基本HDFS配置
    conf.set("fs.defaultFS", hdfsUri)
    conf.set("fs.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem")
    conf.set("fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem")
    
    // 优化配置
    conf.setInt("dfs.client.block.write.buffer.size", 262144) // 256KB buffer
    conf.setBoolean("dfs.client.read.shortcircuit", true)
    conf.setInt("io.file.buffer.size", 131072) // 128KB buffer
    
      // logger.debug(s"Hadoop配置已创建，HDFS URI: $hdfsUri")
    conf
  }
  
  private def initializeCheckpointDirectory(): Unit = {
    try {
      val rootPath = new Path(checkpointRoot)
      if (!fs.exists(rootPath)) {
        fs.mkdirs(rootPath)
      // logger.info(s"创建检查点根目录: $checkpointRoot")
      }
    } catch {
      case ex: Exception =>
      // logger.error(s"初始化检查点目录失败: $checkpointRoot - ${ex.getMessage}", ex)
        throw new RuntimeException(s"无法初始化检查点目录: $checkpointRoot", ex)
    }
  }
  
  private def buildCheckpointPath(path: String, version: Option[String]): Path = {
    val cleanPath = path.stripPrefix("/").stripSuffix("/")
    val versionSuffix = version.map(v => s"_v$v").getOrElse("")
    new Path(checkpointRoot, s"$cleanPath$versionSuffix")
  }
  
  private def saveMetadata(path: String, version: Option[String], dataSize: Long): Unit = {
    try {
      val timestamp = LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME)
      val metadata = s"""{"path":"$path","version":"${version.getOrElse("default")}","size":$dataSize,"timestamp":"$timestamp"}"""
      
      val metadataPath = buildMetadataPath(path, version)
      val outputStream = fs.create(metadataPath, true)
      try {
        outputStream.writeUTF(metadata)
      } finally {
        outputStream.close()
      }
      
      // logger.debug(s"保存元数据: $metadataPath")
    } catch {
      case ex: Exception =>
      // logger.warn(s"保存元数据失败: ${ex.getMessage}")
    }
  }
  
  private def deleteMetadata(path: String, version: Option[String]): Unit = {
    try {
      val metadataPath = buildMetadataPath(path, version)
      if (fs.exists(metadataPath)) {
        fs.delete(metadataPath, false)
      // logger.debug(s"删除元数据: $metadataPath")
      }
    } catch {
      case ex: Exception =>
      // logger.warn(s"删除元数据失败: ${ex.getMessage}")
    }
  }
  
  private def buildMetadataPath(path: String, version: Option[String]): Path = {
    val cleanPath = path.stripPrefix("/").stripSuffix("/")
    val versionSuffix = version.map(v => s"_v$v").getOrElse("")
    new Path(checkpointRoot, s".metadata/$cleanPath$versionSuffix.meta")
  }
}

/**
 * 检查点信息案例类
 */
case class CheckpointInfo(
  path: String,
  version: Option[String],
  size: Long,
  modificationTime: Long,
  owner: String,
  group: String
) {
  def sizeInMB: Double = size / (1024.0 * 1024.0)
  def modificationTimeFormatted: String = {
    java.time.Instant.ofEpochMilli(modificationTime).toString
  }
}

/**
 * HDFSCheckpointManager工厂对象
 */
object HDFSCheckpointManager extends LazyLogging {
  
  /**
   * 使用默认配置创建HDFSCheckpointManager
   */
  def apply(): HDFSCheckpointManager = {
    val hdfsUri = sys.env.getOrElse("HDFS_URI", "hdfs://localhost:9000")
    val checkpointRoot = sys.env.getOrElse("CHECKPOINT_ROOT", "/framework/checkpoints")
      // logger.info(s"使用HDFS URI: $hdfsUri, 检查点根目录: $checkpointRoot")
    new HDFSCheckpointManager(hdfsUri, checkpointRoot)
  }
  
  /**
   * 使用指定配置创建HDFSCheckpointManager
   */
  def apply(hdfsUri: String, checkpointRoot: String = "/framework/checkpoints"): HDFSCheckpointManager = {
    new HDFSCheckpointManager(hdfsUri, checkpointRoot)
  }
  
  /**
   * 测试HDFS连接
   */
  def testConnection(hdfsUri: String): Boolean = {
    val manager = new HDFSCheckpointManager(hdfsUri)
    try {
      manager.listCheckpoints("/")
      // logger.info(s"✓ HDFS连接测试成功: $hdfsUri")
      true
    } catch {
      case ex: Exception =>
      // logger.error(s"✗ HDFS连接测试失败: $hdfsUri - ${ex.getMessage}")
        false
    } finally {
      manager.close()
    }
  }
}